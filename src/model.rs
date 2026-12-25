//! Internal data model. All three signals share the resource and scope
//! envelope and the typed attribute values.

use serde_json::{Map, Value as Json, json};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// An OTLP AnyValue.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Empty,
    String(String),
    Bool(bool),
    Int(i64),
    Double(f64),
    Bytes(Vec<u8>),
    Array(Vec<Value>),
    Map(Vec<(String, Value)>),
}

pub type Attrs = Vec<(String, Value)>;

impl Value {
    pub fn to_json(&self) -> Json {
        match self {
            Value::Empty => Json::Null,
            Value::String(s) => Json::String(s.clone()),
            Value::Bool(b) => Json::Bool(*b),
            Value::Int(i) => json!(i),
            Value::Double(d) => num(*d),
            Value::Bytes(b) => json!({ "$bytes_hex": hex(b) }),
            Value::Array(a) => Json::Array(a.iter().map(Value::to_json).collect()),
            Value::Map(m) => attrs_json(m),
        }
    }

    /// Text form used by filters: strings as they are, everything else as
    /// its JSON text.
    pub fn as_text(&self) -> String {
        match self {
            Value::String(s) => s.clone(),
            Value::Empty => String::new(),
            other => other.to_json().to_string(),
        }
    }
}

pub fn attrs_json(attrs: &Attrs) -> Json {
    let mut m = Map::new();
    for (k, v) in attrs {
        m.insert(k.clone(), v.to_json());
    }
    Json::Object(m)
}

pub fn attr_get<'a>(attrs: &'a Attrs, key: &str) -> Option<&'a Value> {
    attrs.iter().find(|(k, _)| k == key).map(|(_, v)| v)
}

/// JSON has no NaN or infinity, so those become strings.
pub fn num(f: f64) -> Json {
    serde_json::Number::from_f64(f)
        .map(Json::Number)
        .unwrap_or_else(|| Json::String(f.to_string()))
}

pub fn opt_num(f: Option<f64>) -> Json {
    f.map(num).unwrap_or(Json::Null)
}

pub fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(s, "{b:02x}");
    }
    s
}

pub fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

pub fn rfc3339(ns: u64) -> String {
    humantime::format_rfc3339_nanos(UNIX_EPOCH + Duration::from_nanos(ns)).to_string()
}

/// Zero means "not set" in OTLP, which becomes null.
pub fn time_json(ns: u64) -> Json {
    if ns == 0 {
        Json::Null
    } else {
        Json::String(rfc3339(ns))
    }
}

pub(crate) fn id_json(id: &str) -> Json {
    if id.is_empty() {
        Json::Null
    } else {
        Json::String(id.to_owned())
    }
}

#[derive(Debug)]
pub struct Resource {
    /// `service.name`, or `unknown_service` when the sender did not set it.
    pub service: String,
    pub attributes: Attrs,
    /// Attributes in a canonical text form. Part of the series identity,
    /// so two instances of one service stay separate series.
    pub key: String,
}

#[derive(Debug)]
pub struct Scope {
    pub name: String,
    pub version: String,
    pub attributes: Attrs,
}

impl Scope {
    fn to_json(&self) -> Json {
        json!({ "name": self.name, "version": self.version, "attributes": attrs_json(&self.attributes) })
    }
}

#[derive(Debug)]
pub struct LogEntry {
    pub seq: u64,
    pub received_ns: u64,
    pub resource: Arc<Resource>,
    pub scope: Arc<Scope>,
    pub time_ns: u64,
    pub observed_ns: u64,
    pub severity_number: i32,
    pub severity_text: String,
    pub body: Value,
    pub attributes: Attrs,
    pub trace_id: String,
    pub span_id: String,
    pub event_name: String,
}

impl LogEntry {
    /// Record time, falling back to observed time, then to arrival time.
    pub fn effective_time(&self) -> u64 {
        [self.time_ns, self.observed_ns, self.received_ns]
            .into_iter()
            .find(|t| *t != 0)
            .unwrap_or(0)
    }

    /// The severity number, or one derived from the text when the sender
    /// only set the text.
    pub fn effective_severity(&self) -> i32 {
        if self.severity_number > 0 {
            self.severity_number
        } else {
            severity_from_name(&self.severity_text).unwrap_or(0)
        }
    }

    pub fn to_json(&self) -> Json {
        let text = if self.severity_text.is_empty() {
            severity_name(self.severity_number).to_owned()
        } else {
            self.severity_text.clone()
        };
        json!({
            "seq": self.seq,
            "time": time_json(self.time_ns),
            "observed_time": time_json(self.observed_ns),
            "received": time_json(self.received_ns),
            "service": self.resource.service,
            "severity_number": self.severity_number,
            "severity_text": text,
            "body": self.body.to_json(),
            "attributes": attrs_json(&self.attributes),
            "trace_id": id_json(&self.trace_id),
            "span_id": id_json(&self.span_id),
            "event_name": id_json(&self.event_name),
            "resource": attrs_json(&self.resource.attributes),
            "scope": self.scope.to_json(),
        })
    }
}

pub fn severity_name(n: i32) -> &'static str {
    match n {
        1..=4 => "TRACE",
        5..=8 => "DEBUG",
        9..=12 => "INFO",
        13..=16 => "WARN",
        17..=20 => "ERROR",
        21..=24 => "FATAL",
        _ => "",
    }
}

/// Lowest severity number of a named level.
pub fn severity_from_name(name: &str) -> Option<i32> {
    match name.to_ascii_lowercase().as_str() {
        "trace" => Some(1),
        "debug" => Some(5),
        "info" | "information" => Some(9),
        "warn" | "warning" => Some(13),
        "error" | "err" => Some(17),
        "fatal" | "critical" => Some(21),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetricKind {
    Gauge,
    Sum,
    Histogram,
    ExponentialHistogram,
    Summary,
}

impl MetricKind {
    pub fn as_str(self) -> &'static str {
        match self {
            MetricKind::Gauge => "gauge",
            MetricKind::Sum => "sum",
            MetricKind::Histogram => "histogram",
            MetricKind::ExponentialHistogram => "exponential_histogram",
            MetricKind::Summary => "summary",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Number {
    Int(i64),
    Double(f64),
}

impl Number {
    pub fn to_json(self) -> Json {
        match self {
            Number::Int(i) => json!(i),
            Number::Double(d) => num(d),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct ExpBuckets {
    pub offset: i32,
    pub counts: Vec<u64>,
}

#[derive(Debug)]
pub enum PointData {
    Number(Option<Number>),
    Histogram {
        count: u64,
        sum: Option<f64>,
        min: Option<f64>,
        max: Option<f64>,
        bounds: Vec<f64>,
        counts: Vec<u64>,
    },
    ExpHistogram {
        count: u64,
        sum: Option<f64>,
        min: Option<f64>,
        max: Option<f64>,
        scale: i32,
        zero_count: u64,
        zero_threshold: f64,
        positive: ExpBuckets,
        negative: ExpBuckets,
    },
    Summary {
        count: u64,
        sum: f64,
        quantiles: Vec<(f64, f64)>,
    },
}

#[derive(Debug)]
pub struct Exemplar {
    pub time_ns: u64,
    pub value: Option<Number>,
    pub trace_id: String,
    pub span_id: String,
    pub attributes: Attrs,
}

/// One data point of one series. The metric level fields are repeated on
/// every point so a point can be filtered and shown on its own.
#[derive(Debug)]
pub struct MetricPoint {
    pub seq: u64,
    pub received_ns: u64,
    pub resource: Arc<Resource>,
    pub scope: Arc<Scope>,
    pub name: String,
    pub description: String,
    pub unit: String,
    pub kind: MetricKind,
    /// `delta` or `cumulative`, for the kinds that have a temporality.
    pub temporality: Option<&'static str>,
    pub monotonic: Option<bool>,
    pub attributes: Attrs,
    /// Attributes in a canonical text form, the series identity.
    pub attr_key: String,
    pub start_ns: u64,
    pub time_ns: u64,
    pub data: PointData,
    pub exemplars: Vec<Exemplar>,
}

impl MetricPoint {
    pub fn effective_time(&self) -> u64 {
        if self.time_ns != 0 {
            self.time_ns
        } else {
            self.received_ns
        }
    }

    /// The point with its metric and series identity, for output that
    /// shows points one by one and not grouped into series.
    pub fn to_flat_json(&self) -> Json {
        let mut m = Map::new();
        m.insert("service".into(), json!(self.resource.service));
        m.insert("name".into(), json!(self.name));
        m.insert("kind".into(), json!(self.kind.as_str()));
        m.insert("unit".into(), json!(self.unit));
        m.insert("temporality".into(), json!(self.temporality));
        m.insert("monotonic".into(), json!(self.monotonic));
        m.insert("attributes".into(), attrs_json(&self.attributes));
        if let Json::Object(point) = self.to_json(&[0.5, 0.95, 0.99]) {
            m.extend(point);
        }
        m.insert("resource".into(), attrs_json(&self.resource.attributes));
        m.insert("scope".into(), self.scope.to_json());
        Json::Object(m)
    }

    pub fn to_json(&self, quantiles: &[f64]) -> Json {
        let mut m = Map::new();
        m.insert("seq".into(), json!(self.seq));
        m.insert("time".into(), time_json(self.time_ns));
        m.insert("start_time".into(), time_json(self.start_ns));
        m.insert("received".into(), time_json(self.received_ns));
        match &self.data {
            PointData::Number(n) => {
                m.insert("value".into(), n.map(Number::to_json).unwrap_or(Json::Null));
            }
            PointData::Histogram {
                count,
                sum,
                min,
                max,
                bounds,
                counts,
            } => {
                m.insert("count".into(), json!(count));
                m.insert("sum".into(), opt_num(*sum));
                m.insert("min".into(), opt_num(*min));
                m.insert("max".into(), opt_num(*max));
                m.insert("bounds".into(), bounds.iter().map(|b| num(*b)).collect());
                m.insert("bucket_counts".into(), json!(counts));
            }
            PointData::ExpHistogram {
                count,
                sum,
                min,
                max,
                scale,
                zero_count,
                zero_threshold,
                positive,
                negative,
            } => {
                m.insert("count".into(), json!(count));
                m.insert("sum".into(), opt_num(*sum));
                m.insert("min".into(), opt_num(*min));
                m.insert("max".into(), opt_num(*max));
                m.insert("scale".into(), json!(scale));
                m.insert("zero_count".into(), json!(zero_count));
                m.insert("zero_threshold".into(), num(*zero_threshold));
                m.insert(
                    "positive".into(),
                    json!({ "offset": positive.offset, "bucket_counts": positive.counts }),
                );
                m.insert(
                    "negative".into(),
                    json!({ "offset": negative.offset, "bucket_counts": negative.counts }),
                );
            }
            PointData::Summary {
                count,
                sum,
                quantiles,
            } => {
                m.insert("count".into(), json!(count));
                m.insert("sum".into(), num(*sum));
                m.insert(
                    "quantile_values".into(),
                    quantiles
                        .iter()
                        .map(|(q, v)| json!({ "quantile": num(*q), "value": num(*v) }))
                        .collect(),
                );
            }
        }
        if matches!(
            self.data,
            PointData::Histogram { .. } | PointData::ExpHistogram { .. }
        ) {
            let mut qs = Map::new();
            for q in quantiles {
                qs.insert(
                    q.to_string(),
                    opt_num(crate::query::point_quantile(&self.data, *q)),
                );
            }
            m.insert("quantiles".into(), Json::Object(qs));
        }
        if !self.exemplars.is_empty() {
            m.insert(
                "exemplars".into(),
                self.exemplars
                    .iter()
                    .map(|e| {
                        json!({
                            "time": time_json(e.time_ns),
                            "value": e.value.map(Number::to_json).unwrap_or(Json::Null),
                            "trace_id": id_json(&e.trace_id),
                            "span_id": id_json(&e.span_id),
                            "attributes": attrs_json(&e.attributes),
                        })
                    })
                    .collect(),
            );
        }
        Json::Object(m)
    }
}

#[derive(Debug)]
pub struct SpanEvent {
    pub time_ns: u64,
    pub name: String,
    pub attributes: Attrs,
}

#[derive(Debug)]
pub struct SpanLink {
    pub trace_id: String,
    pub span_id: String,
    pub trace_state: String,
    pub attributes: Attrs,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpanStatus {
    Unset,
    Ok,
    Error,
}

impl SpanStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            SpanStatus::Unset => "unset",
            SpanStatus::Ok => "ok",
            SpanStatus::Error => "error",
        }
    }
}

#[derive(Debug)]
pub struct SpanEntry {
    pub seq: u64,
    pub received_ns: u64,
    pub resource: Arc<Resource>,
    pub scope: Arc<Scope>,
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: String,
    pub trace_state: String,
    pub name: String,
    pub kind: &'static str,
    pub start_ns: u64,
    pub end_ns: u64,
    pub status: SpanStatus,
    pub status_message: String,
    pub attributes: Attrs,
    pub events: Vec<SpanEvent>,
    pub links: Vec<SpanLink>,
}

pub fn duration_ms(start_ns: u64, end_ns: u64) -> f64 {
    end_ns.saturating_sub(start_ns) as f64 / 1e6
}

impl SpanEntry {
    pub fn to_json(&self) -> Json {
        json!({
            "seq": self.seq,
            "trace_id": self.trace_id,
            "span_id": self.span_id,
            "parent_span_id": id_json(&self.parent_span_id),
            "trace_state": id_json(&self.trace_state),
            "name": self.name,
            "kind": self.kind,
            "service": self.resource.service,
            "start": time_json(self.start_ns),
            "end": time_json(self.end_ns),
            "duration_ms": duration_ms(self.start_ns, self.end_ns),
            "status": self.status.as_str(),
            "status_message": self.status_message,
            "attributes": attrs_json(&self.attributes),
            "events": self.events.iter().map(|e| json!({
                "time": time_json(e.time_ns),
                "name": e.name,
                "attributes": attrs_json(&e.attributes),
            })).collect::<Vec<_>>(),
            "links": self.links.iter().map(|l| json!({
                "trace_id": l.trace_id,
                "span_id": l.span_id,
                "trace_state": id_json(&l.trace_state),
                "attributes": attrs_json(&l.attributes),
            })).collect::<Vec<_>>(),
            "received": time_json(self.received_ns),
            "resource": attrs_json(&self.resource.attributes),
            "scope": self.scope.to_json(),
        })
    }
}
