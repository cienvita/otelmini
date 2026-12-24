//! OTLP/HTTP: POST /v1/logs, /v1/metrics, /v1/traces, as protobuf or JSON,
//! optionally gzip compressed.

use crate::serve::Peer;
use crate::status::RpcStatus;
use crate::store::Signal;
use crate::{App, ingest};
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Extension, Router};
use prost::Message;
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::io::Read;
use std::sync::Arc;

const PROTOBUF: &str = "application/x-protobuf";
const JSON: &str = "application/json";

pub fn router(app: Arc<App>) -> Router {
    Router::new()
        .route(
            "/v1/logs",
            post(|s, p, h, b| export(s, p, h, b, Signal::Logs, ingest::logs)),
        )
        .route(
            "/v1/metrics",
            post(|s, p, h, b| export(s, p, h, b, Signal::Metrics, ingest::metrics)),
        )
        .route(
            "/v1/traces",
            post(|s, p, h, b| export(s, p, h, b, Signal::Traces, ingest::traces)),
        )
        // The handler enforces its own limit so it can count the rejection.
        .layer(DefaultBodyLimit::disable())
        .with_state(app)
}

struct Reject {
    status: StatusCode,
    reason: String,
    decode_error: bool,
    bytes: usize,
}

fn header_token(headers: &HeaderMap, name: header::HeaderName) -> String {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase()
}

fn gunzip(data: &[u8], max: usize) -> Result<Vec<u8>, Reject> {
    let mut out = Vec::new();
    flate2::read::GzDecoder::new(data)
        .take(max as u64 + 1)
        .read_to_end(&mut out)
        .map_err(|e| Reject {
            status: StatusCode::BAD_REQUEST,
            reason: format!("invalid gzip body: {e}"),
            decode_error: true,
            bytes: data.len(),
        })?;
    if out.len() > max {
        return Err(Reject {
            status: StatusCode::PAYLOAD_TOO_LARGE,
            reason: format!("decompressed body is larger than {max} bytes"),
            decode_error: false,
            bytes: data.len(),
        });
    }
    Ok(out)
}

async fn decode<Req>(app: &App, headers: &HeaderMap, body: Body) -> Result<(Req, usize), Reject>
where
    Req: Message + Default + DeserializeOwned,
{
    let reject = |status, reason: String, bytes| Reject {
        status,
        reason,
        decode_error: false,
        bytes,
    };
    let content_type = header_token(headers, header::CONTENT_TYPE);
    if content_type != PROTOBUF && content_type != JSON {
        return Err(reject(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            format!("unsupported content type '{content_type}', expected {PROTOBUF} or {JSON}"),
            0,
        ));
    }
    let max = app.limits.max_body_bytes;
    let raw = axum::body::to_bytes(body, max).await.map_err(|e| {
        reject(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("body is larger than {max} bytes or could not be read: {e}"),
            0,
        )
    })?;
    let bytes = raw.len();
    let data = match header_token(headers, header::CONTENT_ENCODING).as_str() {
        "" | "identity" => raw.to_vec(),
        "gzip" => gunzip(&raw, app.limits.max_decompressed_bytes)?,
        other => {
            return Err(reject(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                format!("unsupported content encoding '{other}', expected gzip"),
                bytes,
            ));
        }
    };
    let decoded = if content_type == JSON {
        serde_json::from_slice::<Req>(&data).map_err(|e| e.to_string())
    } else {
        Req::decode(data.as_slice()).map_err(|e| e.to_string())
    };
    match decoded {
        Ok(req) => Ok((req, bytes)),
        Err(e) => Err(Reject {
            status: StatusCode::BAD_REQUEST,
            reason: format!("cannot decode {content_type} body: {e}"),
            decode_error: true,
            bytes,
        }),
    }
}

fn typed(status: StatusCode, content_type: &'static str, body: Vec<u8>) -> Response {
    let mut resp = (status, body).into_response();
    resp.headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    resp
}

async fn export<Req, Resp>(
    State(app): State<Arc<App>>,
    Extension(peer): Extension<Peer>,
    headers: HeaderMap,
    body: Body,
    signal: Signal,
    store: fn(&App, &str, usize, Req) -> Resp,
) -> Response
where
    Req: Message + Default + DeserializeOwned,
    Resp: Message + Serialize,
{
    let sender = peer.sender();
    let json = header_token(&headers, header::CONTENT_TYPE) == JSON;
    if header_token(&headers, header::CONTENT_ENCODING) == "gzip" {
        app.store.record_compressed(signal, &sender);
    }
    match decode::<Req>(&app, &headers, body).await {
        Ok((req, bytes)) => {
            let resp = store(&app, &sender, bytes, req);
            if json {
                match serde_json::to_value(&resp) {
                    Ok(mut body) => {
                        // An absent partial success is an absent field,
                        // not a null one.
                        if let Some(m) = body.as_object_mut() {
                            m.retain(|_, v| !v.is_null());
                        }
                        typed(StatusCode::OK, JSON, body.to_string().into_bytes())
                    }
                    Err(e) => {
                        tracing::error!(error = %e, "cannot encode response");
                        StatusCode::INTERNAL_SERVER_ERROR.into_response()
                    }
                }
            } else {
                typed(StatusCode::OK, PROTOBUF, resp.encode_to_vec())
            }
        }
        Err(r) => {
            app.store
                .record_rejected_request(signal, &sender, r.bytes, r.decode_error);
            app.store.log_rejection(serde_json::json!({
                "signal": signal.as_str(),
                "transport": "http",
                "sender": sender,
                "status": r.status.as_u16(),
                "reason": r.reason,
            }));
            tracing::warn!(
                signal = signal.as_str(),
                transport = "http",
                sender,
                status = r.status.as_u16(),
                reason = r.reason,
                "request rejected"
            );
            // google.rpc.Code: RESOURCE_EXHAUSTED for a body over a size
            // limit, INVALID_ARGUMENT for the rest.
            let code = if r.status == StatusCode::PAYLOAD_TOO_LARGE {
                8
            } else {
                3
            };
            let status = RpcStatus::new(code, r.reason);
            if json {
                let body = serde_json::json!({ "code": status.code, "message": status.message });
                typed(r.status, JSON, body.to_string().into_bytes())
            } else {
                typed(r.status, PROTOBUF, status.encode_to_vec())
            }
        }
    }
}
