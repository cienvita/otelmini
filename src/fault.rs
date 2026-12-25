//! Fault modes for the two OTLP listeners, switchable at runtime. The
//! admin listener is never affected.

use crate::status::RpcStatus;
use crate::store::Signal;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use prost::Message;
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::watch;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum Fault {
    /// Normal operation.
    None,
    /// Close the listening sockets, so connects are refused.
    Refuse,
    /// Accept the request and never answer it.
    Hang,
    /// Ingest the request, then hold the response back.
    Slow { delay_ms: u64 },
    /// Start a response and drop the connection partway through the body.
    Close,
    /// Answer with a retryable status without ingesting.
    Status {
        status: u16,
        #[serde(default)]
        retry_after_s: Option<u64>,
    },
    /// Answer with a redirect without ingesting.
    Redirect {
        location: String,
        #[serde(default = "default_redirect")]
        status: u16,
    },
}

fn default_redirect() -> u16 {
    307
}

/// What `PUT /api/fault` takes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FaultSpec {
    #[serde(flatten)]
    pub fault: Fault,
    /// Apply to this many requests, then go back to normal. Not used by
    /// `refuse`, which works on connections.
    #[serde(default)]
    pub times: Option<u64>,
    /// Apply to requests of this signal only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal: Option<Signal>,
    /// Count `times` for each signal on its own, so every signal sees
    /// the fault that many times whatever order the requests come in.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub per_signal: bool,
    /// Apply to requests carrying records of this `service.name` only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service: Option<String>,
}

impl FaultSpec {
    fn none() -> Self {
        FaultSpec {
            fault: Fault::None,
            times: None,
            signal: None,
            per_signal: false,
            service: None,
        }
    }
}

struct Active {
    spec: FaultSpec,
    /// One counter per signal with `per_signal`, otherwise the first.
    remaining: [AtomicU64; 3],
}

pub struct Faults {
    tx: watch::Sender<Arc<Active>>,
    generation: watch::Sender<u64>,
}

impl Default for Faults {
    fn default() -> Self {
        Self::new()
    }
}

fn active(spec: FaultSpec) -> Arc<Active> {
    let times = spec.times.unwrap_or(0);
    Arc::new(Active {
        remaining: std::array::from_fn(|_| AtomicU64::new(times)),
        spec,
    })
}

impl Faults {
    pub fn new() -> Self {
        Faults {
            tx: watch::channel(active(FaultSpec::none())).0,
            generation: watch::channel(0).0,
        }
    }

    pub fn set(&self, spec: FaultSpec) -> Result<(), String> {
        match &spec.fault {
            Fault::Status { status, .. } if !(400..=599).contains(status) => {
                return Err(format!("status {status} is not a 4xx or 5xx status"));
            }
            Fault::Redirect { status, .. } if !(300..=399).contains(status) => {
                return Err(format!("status {status} is not a 3xx status"));
            }
            Fault::Redirect { location, .. } if location.trim().is_empty() => {
                return Err("location is required for a redirect".to_owned());
            }
            Fault::Redirect { location, .. } if HeaderValue::from_str(location).is_err() => {
                return Err("location is not a valid header value".to_owned());
            }
            _ => {}
        }
        if spec.times == Some(0) {
            return Err("times must be at least 1".to_owned());
        }
        if spec.fault == Fault::Refuse
            && (spec.times.is_some()
                || spec.signal.is_some()
                || spec.per_signal
                || spec.service.is_some())
        {
            return Err(
                "times, signal, per_signal and service do not apply to refuse, \
                 which closes the port"
                    .to_owned(),
            );
        }
        if spec.service.as_deref() == Some("") {
            return Err("service must not be empty".to_owned());
        }
        if spec.per_signal && spec.times.is_none() {
            return Err("per_signal needs times".to_owned());
        }
        self.replace(spec);
        Ok(())
    }

    pub fn clear(&self) {
        self.replace(FaultSpec::none());
    }

    fn replace(&self, spec: FaultSpec) {
        self.tx.send_replace(active(spec));
        self.generation.send_modify(|g| *g += 1);
    }

    /// Fires whenever the fault mode is set or cleared.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.generation.subscribe()
    }

    /// The service the current fault is limited to, if it has one and
    /// could still apply to a request of `signal`. None once its count
    /// is used up, so later requests are not read for nothing.
    fn scoped(&self, signal: Option<Signal>) -> Option<String> {
        let a = self.tx.borrow().clone();
        let service = a.spec.service.clone()?;
        if a.spec.signal.is_some() && a.spec.signal != signal {
            return None;
        }
        if a.spec.times.is_some() {
            let counter = if a.spec.per_signal {
                signal? as usize
            } else {
                0
            };
            if a.remaining[counter].load(Ordering::Relaxed) == 0 {
                return None;
            }
        }
        Some(service)
    }

    pub fn refusing(&self) -> bool {
        self.tx.borrow().spec.fault == Fault::Refuse
    }

    pub fn current(&self) -> Json {
        let a = self.tx.borrow().clone();
        let mut j = serde_json::to_value(&a.spec).unwrap_or_else(|_| json!({}));
        let left = |i: usize| a.remaining[i].load(Ordering::Relaxed);
        if a.spec.times.is_some() {
            j["remaining"] = if a.spec.per_signal {
                let mut m = serde_json::Map::new();
                for s in Signal::ALL {
                    m.insert(s.as_str().to_owned(), json!(left(s as usize)));
                }
                Json::Object(m)
            } else {
                json!(left(0))
            };
        }
        j
    }

    /// The fault to apply to one request, using up one of `times`.
    /// `signal` is None for a path that is not an OTLP export.
    /// `checked` is the service the request was found to carry records
    /// of; a fault replaced while the body was read may be for another.
    fn take(&self, signal: Option<Signal>, checked: Option<&str>) -> Fault {
        let a = self.tx.borrow().clone();
        if a.spec.service.as_deref() != checked {
            return Fault::None;
        }
        if a.spec.signal.is_some() && a.spec.signal != signal {
            return Fault::None;
        }
        let counter = match (a.spec.per_signal, signal) {
            (false, _) => 0,
            (true, Some(s)) => s as usize,
            (true, None) => return Fault::None,
        };
        if a.spec.times.is_some() {
            let used = a.remaining[counter]
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1));
            if used.is_err() {
                return Fault::None;
            }
        }
        a.spec.fault.clone()
    }
}

#[derive(Clone)]
pub struct FaultLayer {
    pub faults: Arc<Faults>,
    /// gRPC carries its status in headers and trailers, not the HTTP status.
    pub grpc: bool,
    pub limits: crate::Limits,
}

/// The part of an export request that says who sent it. All three
/// request types have this shape, and prost skips the other fields.
#[derive(Clone, PartialEq, Message)]
struct Sender {
    #[prost(message, repeated, tag = "1")]
    resources: Vec<SenderResource>,
}

#[derive(Clone, PartialEq, Message)]
struct SenderResource {
    #[prost(message, optional, tag = "1")]
    resource: Option<opentelemetry_proto::tonic::resource::v1::Resource>,
    #[prost(message, repeated, tag = "2")]
    scopes: Vec<SenderScope>,
}

/// ScopeLogs, ScopeSpans or ScopeMetrics: the records are field 2 in
/// each, and only their number matters here.
#[derive(Clone, PartialEq, Message)]
struct SenderScope {
    #[prost(bytes = "vec", repeated, tag = "2")]
    records: Vec<Vec<u8>>,
}

impl SenderScope {
    /// Whether the scope has anything that would be stored. For metrics
    /// that is data points, and a metric can come without any.
    fn has_records(&self, metrics: bool) -> bool {
        if !metrics {
            return !self.records.is_empty();
        }
        self.records.iter().any(|m| {
            MetricPoints::decode(m.as_slice()).is_ok_and(|m| {
                [m.gauge, m.sum, m.histogram, m.exponential, m.summary]
                    .iter()
                    .flatten()
                    .any(|data| !data.points.is_empty())
            })
        })
    }
}

/// A Metric, down to whether its data has points. The five kinds are
/// one oneof, and each keeps its points in field 1.
#[derive(Clone, PartialEq, Message)]
struct MetricPoints {
    #[prost(message, optional, tag = "5")]
    gauge: Option<PointList>,
    #[prost(message, optional, tag = "7")]
    sum: Option<PointList>,
    #[prost(message, optional, tag = "9")]
    histogram: Option<PointList>,
    #[prost(message, optional, tag = "10")]
    exponential: Option<PointList>,
    #[prost(message, optional, tag = "11")]
    summary: Option<PointList>,
}

#[derive(Clone, PartialEq, Message)]
struct PointList {
    #[prost(message, repeated, tag = "1")]
    points: Vec<Unread>,
}

#[derive(Clone, PartialEq, Message)]
struct Unread {}

fn gunzip(data: &[u8], max: usize) -> Option<Vec<u8>> {
    use std::io::Read;
    let mut out = Vec::new();
    flate2::read::GzDecoder::new(data)
        .take(max as u64)
        .read_to_end(&mut out)
        .ok()?;
    Some(out)
}

/// Whether an export request body has records of `service`. A body that
/// cannot be read says no, and is left for the handler to refuse.
fn names_service(
    l: &FaultLayer,
    req: &axum::http::request::Parts,
    body: &[u8],
    json: bool,
    service: &str,
    signal: Option<Signal>,
) -> bool {
    let metrics = signal == Some(Signal::Metrics);
    let max = l.limits.max_decompressed_bytes;
    let plain = if l.grpc {
        // One length-prefixed message: a compressed flag and four
        // bytes of length.
        match body {
            [0, _, _, _, _, rest @ ..] => Some(rest.to_vec()),
            [1, _, _, _, _, rest @ ..] => gunzip(rest, max),
            _ => None,
        }
    } else {
        let gzipped = req
            .headers
            .get(header::CONTENT_ENCODING)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("gzip"));
        if gzipped {
            gunzip(body, max)
        } else {
            Some(body.to_vec())
        }
    };
    let Some(plain) = plain else {
        return false;
    };
    if json && !l.grpc {
        let Ok(doc) = serde_json::from_slice::<Json>(&plain) else {
            return false;
        };
        let named = |r: &Json| {
            // A resource with no records sends nothing for the service.
            let has_records = [
                ("scopeLogs", "logRecords"),
                ("scopeSpans", "spans"),
                ("scopeMetrics", "metrics"),
            ]
            .iter()
            .any(|(scopes, records)| {
                let list = |v: &Json| v.as_array().cloned().unwrap_or_default();
                list(&r[*scopes])
                    .iter()
                    .flat_map(|s| list(&s[*records]))
                    .any(|record| {
                        // A metric counts by its data points.
                        *records != "metrics"
                            || [
                                "gauge",
                                "sum",
                                "histogram",
                                "exponentialHistogram",
                                "summary",
                            ]
                            .iter()
                            .any(|kind| !list(&record[*kind]["dataPoints"]).is_empty())
                    })
            });
            has_records
                && r["resource"]["attributes"].as_array().is_some_and(|attrs| {
                    attrs
                        .iter()
                        .any(|a| a["key"] == "service.name" && a["value"]["stringValue"] == service)
                })
        };
        return ["resourceLogs", "resourceMetrics", "resourceSpans"]
            .iter()
            .filter_map(|k| doc[k].as_array())
            .flatten()
            .any(named);
    }
    use opentelemetry_proto::tonic::common::v1::any_value::Value as V;
    let Ok(sender) = Sender::decode(plain.as_slice()) else {
        return false;
    };
    sender
        .resources
        .iter()
        .filter(|r| r.scopes.iter().any(|s| s.has_records(metrics)))
        .filter_map(|r| r.resource.as_ref())
        .flat_map(|r| &r.attributes)
        .any(|a| {
            a.key == "service.name"
                && matches!(
                    a.value.as_ref().and_then(|v| v.value.as_ref()),
                    Some(V::StringValue(s)) if s == service
                )
        })
}

/// Request level faults. `refuse` is handled by the accept loop.
pub async fn inject(State(l): State<FaultLayer>, req: Request, next: Next) -> Response {
    // An OTLP/HTTP error body is in the encoding the request used.
    let json = req
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.trim()
                .to_ascii_lowercase()
                .starts_with("application/json")
        });
    // A fault for one service has to read the body to see whose it is.
    let signal = Signal::from_path(req.uri().path());
    let mut req = req;
    let service = l.faults.scoped(signal);
    if let Some(service) = &service {
        use futures_util::StreamExt;
        let (parts, body) = req.into_parts();
        // A gRPC body has five bytes of framing before the message.
        let limit = l.limits.max_body_bytes + if l.grpc { 5 } else { 0 };
        let mut stream = body.into_data_stream();
        let mut chunks = Vec::new();
        let (mut size, mut whole) = (0usize, true);
        while let Some(chunk) = stream.next().await {
            whole = chunk.is_ok();
            size += chunk.as_ref().map_or(0, Bytes::len);
            chunks.push(chunk);
            if !whole || size > limit {
                whole = false;
                break;
            }
        }
        if !whole {
            // Too large or broken off: hand it on as it came, so the
            // handler refuses it and counts it the usual way.
            let rest = futures_util::stream::iter(chunks).chain(stream);
            return next
                .run(Request::from_parts(parts, Body::from_stream(rest)))
                .await;
        }
        let mut bytes = Vec::with_capacity(size);
        for chunk in chunks.into_iter().flatten() {
            bytes.extend_from_slice(&chunk);
        }
        let named = names_service(&l, &parts, &bytes, json, service, signal);
        req = Request::from_parts(parts, Body::from(bytes));
        if !named {
            return next.run(req).await;
        }
    }
    match l.faults.take(signal, service.as_deref()) {
        Fault::None | Fault::Refuse => next.run(req).await,
        Fault::Hang => {
            // The accept loop drops every connection when the mode changes,
            // which is what ends this request.
            let mut rx = l.faults.subscribe();
            let _ = rx.changed().await;
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
        Fault::Slow { delay_ms } => {
            let resp = next.run(req).await;
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            resp
        }
        Fault::Close => {
            let chunks: [Result<Bytes, std::io::Error>; 2] = [
                Ok(Bytes::from_static(&[0; 8])),
                Err(std::io::Error::other("fault: close mid-response")),
            ];
            let mut resp = Response::new(Body::from_stream(futures_util::stream::iter(chunks)));
            let headers = resp.headers_mut();
            if l.grpc {
                headers.insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("application/grpc"),
                );
            } else {
                headers.insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("application/x-protobuf"),
                );
                headers.insert(header::CONTENT_LENGTH, HeaderValue::from_static("1024"));
            }
            resp
        }
        Fault::Status {
            status,
            retry_after_s,
        } => {
            let message = format!("fault: status {status}");
            if l.grpc {
                let code = if status == 429 {
                    tonic::Code::ResourceExhausted
                } else {
                    tonic::Code::Unavailable
                };
                let st = match retry_after_s {
                    Some(s) => {
                        let details = RpcStatus::new(code as i32, message.clone())
                            .with_retry_after(s)
                            .encode_to_vec();
                        tonic::Status::with_details(code, message, details.into())
                    }
                    None => tonic::Status::new(code, message),
                };
                let (parts, body) = st.into_http::<tonic::body::Body>().into_parts();
                return Response::from_parts(parts, Body::new(body));
            }
            let code = StatusCode::from_u16(status).unwrap_or(StatusCode::SERVICE_UNAVAILABLE);
            let rpc_code = if status == 429 { 8 } else { 14 };
            let (content_type, body) = if json {
                let mut body = serde_json::json!({ "code": rpc_code, "message": message });
                if let Some(s) = retry_after_s {
                    body["details"] = serde_json::json!([{
                        "@type": "type.googleapis.com/google.rpc.RetryInfo",
                        "retryDelay": format!("{s}s"),
                    }]);
                }
                ("application/json", body.to_string().into_bytes())
            } else {
                let mut st = RpcStatus::new(rpc_code, message);
                if let Some(s) = retry_after_s {
                    st = st.with_retry_after(s);
                }
                ("application/x-protobuf", st.encode_to_vec())
            };
            let mut resp = (code, body).into_response();
            resp.headers_mut()
                .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
            if let Some(s) = retry_after_s {
                resp.headers_mut()
                    .insert(header::RETRY_AFTER, HeaderValue::from(s));
            }
            resp
        }
        Fault::Redirect { location, status } => {
            let code = StatusCode::from_u16(status).unwrap_or(StatusCode::TEMPORARY_REDIRECT);
            let mut resp = code.into_response();
            if let Ok(v) = HeaderValue::from_str(&location) {
                resp.headers_mut().insert(header::LOCATION, v);
            }
            resp
        }
    }
}
