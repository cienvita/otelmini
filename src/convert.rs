//! OTLP protobuf messages to the internal model.

use crate::model::*;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1 as pc;
use opentelemetry_proto::tonic::metrics::v1 as pm;
use opentelemetry_proto::tonic::resource::v1 as pr;
use std::sync::Arc;

/// Records taken from one export request, and how many were refused.
pub struct Converted<T> {
    pub records: Vec<T>,
    pub rejected: i64,
    /// Why the first refused record was refused.
    pub reason: String,
}

impl<T> Converted<T> {
    fn new() -> Self {
        Converted {
            records: Vec::new(),
            rejected: 0,
            reason: String::new(),
        }
    }

    fn reject(&mut self, count: usize, reason: impl FnOnce() -> String) {
        if self.rejected == 0 {
            self.reason = reason();
        }
        self.rejected += count as i64;
    }
}

fn value(v: Option<pc::AnyValue>) -> Value {
    use pc::any_value::Value as V;
    match v.and_then(|v| v.value) {
        None => Value::Empty,
        Some(V::StringValue(s)) => Value::String(s),
        Some(V::BoolValue(b)) => Value::Bool(b),
        Some(V::IntValue(i)) => Value::Int(i),
        Some(V::DoubleValue(d)) => Value::Double(d),
        Some(V::BytesValue(b)) => Value::Bytes(b),
        Some(V::ArrayValue(a)) => {
            Value::Array(a.values.into_iter().map(|v| value(Some(v))).collect())
        }
        Some(V::KvlistValue(k)) => Value::Map(attrs(k.values)),
        // Profiles-only variants have no meaning for these three signals.
        Some(_) => Value::Empty,
    }
}

fn attrs(kvs: Vec<pc::KeyValue>) -> Attrs {
    kvs.into_iter()
        .map(|kv| (kv.key, value(kv.value)))
        .collect()
}

fn resource(r: Option<pr::Resource>) -> Arc<Resource> {
    let attributes = r.map(|r| attrs(r.attributes)).unwrap_or_default();
    let service = attr_get(&attributes, "service.name")
        .map(Value::as_text)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown_service".to_owned());
    Arc::new(Resource {
        service,
        key: attr_key(&attributes),
        attributes,
    })
}

fn scope(s: Option<pc::InstrumentationScope>) -> Arc<Scope> {
    let s = s.unwrap_or_default();
    Arc::new(Scope {
        name: s.name,
        version: s.version,
        attributes: attrs(s.attributes),
    })
}

fn id_ok(id: &[u8], len: usize, required: bool) -> bool {
    if id.is_empty() {
        return !required;
    }
    id.len() == len && (!required || id.iter().any(|b| *b != 0))
}

pub fn logs(req: ExportLogsServiceRequest, now: u64) -> Converted<LogEntry> {
    let mut out = Converted::new();
    for rl in req.resource_logs {
        let res = resource(rl.resource);
        for sl in rl.scope_logs {
            let sc = scope(sl.scope);
            for r in sl.log_records {
                if !id_ok(&r.trace_id, 16, false) || !id_ok(&r.span_id, 8, false) {
                    out.reject(1, || {
                        "log record trace_id must be 16 bytes and span_id 8 bytes when set"
                            .to_owned()
                    });
                    continue;
                }
                out.records.push(LogEntry {
                    seq: 0,
                    received_ns: now,
                    resource: res.clone(),
                    scope: sc.clone(),
                    time_ns: r.time_unix_nano,
                    observed_ns: r.observed_time_unix_nano,
                    severity_number: r.severity_number,
                    severity_text: r.severity_text,
                    body: value(r.body),
                    attributes: attrs(r.attributes),
                    trace_id: hex(&r.trace_id),
                    span_id: hex(&r.span_id),
                    event_name: r.event_name,
                });
            }
        }
    }
    out
}

fn span_kind(k: i32) -> &'static str {
    match k {
        1 => "internal",
        2 => "server",
        3 => "client",
        4 => "producer",
        5 => "consumer",
        _ => "unspecified",
    }
}

pub fn spans(req: ExportTraceServiceRequest, now: u64) -> Converted<SpanEntry> {
    let mut out = Converted::new();
    for rs in req.resource_spans {
        let res = resource(rs.resource);
        for ss in rs.scope_spans {
            let sc = scope(ss.scope);
            for s in ss.spans {
                if !id_ok(&s.trace_id, 16, true) || !id_ok(&s.span_id, 8, true) {
                    out.reject(1, || {
                        format!(
                            "span '{}' needs a non-zero 16 byte trace_id and 8 byte span_id",
                            s.name
                        )
                    });
                    continue;
                }
                if !id_ok(&s.parent_span_id, 8, false) {
                    out.reject(1, || {
                        format!("span '{}' parent_span_id must be 8 bytes when set", s.name)
                    });
                    continue;
                }
                let (status, status_message) = match s.status {
                    Some(st) => (
                        match st.code {
                            1 => SpanStatus::Ok,
                            2 => SpanStatus::Error,
                            _ => SpanStatus::Unset,
                        },
                        st.message,
                    ),
                    None => (SpanStatus::Unset, String::new()),
                };
                out.records.push(SpanEntry {
                    seq: 0,
                    received_ns: now,
                    resource: res.clone(),
                    scope: sc.clone(),
                    trace_id: hex(&s.trace_id),
                    span_id: hex(&s.span_id),
                    parent_span_id: hex(&s.parent_span_id),
                    trace_state: s.trace_state,
                    name: s.name,
                    kind: span_kind(s.kind),
                    start_ns: s.start_time_unix_nano,
                    end_ns: s.end_time_unix_nano,
                    status,
                    status_message,
                    attributes: attrs(s.attributes),
                    events: s
                        .events
                        .into_iter()
                        .map(|e| SpanEvent {
                            time_ns: e.time_unix_nano,
                            name: e.name,
                            attributes: attrs(e.attributes),
                        })
                        .collect(),
                    links: s
                        .links
                        .into_iter()
                        .map(|l| SpanLink {
                            trace_id: hex(&l.trace_id),
                            span_id: hex(&l.span_id),
                            trace_state: l.trace_state,
                            attributes: attrs(l.attributes),
                        })
                        .collect(),
                });
            }
        }
    }
    out
}

fn temporality(t: i32) -> Option<&'static str> {
    match t {
        1 => Some("delta"),
        2 => Some("cumulative"),
        _ => None,
    }
}

fn exemplars(ex: Vec<pm::Exemplar>) -> Vec<Exemplar> {
    use pm::exemplar::Value as V;
    ex.into_iter()
        .map(|e| Exemplar {
            time_ns: e.time_unix_nano,
            value: e.value.map(|v| match v {
                V::AsDouble(d) => Number::Double(d),
                V::AsInt(i) => Number::Int(i),
            }),
            trace_id: hex(&e.trace_id),
            span_id: hex(&e.span_id),
            attributes: attrs(e.filtered_attributes),
        })
        .collect()
}

/// Attributes sorted by key and rendered as text, so two points with the
/// same attribute set in a different order land in the same series.
fn attr_key(attributes: &Attrs) -> String {
    let mut pairs: Vec<(&str, String)> = attributes
        .iter()
        .map(|(k, v)| (k.as_str(), v.to_json().to_string()))
        .collect();
    pairs.sort();
    let mut key = String::new();
    for (k, v) in pairs {
        key.push_str(k);
        key.push('=');
        key.push_str(&v);
        key.push('\u{1f}');
    }
    key
}

fn exp_buckets(b: Option<pm::exponential_histogram_data_point::Buckets>) -> ExpBuckets {
    b.map(|b| ExpBuckets {
        offset: b.offset,
        counts: b.bucket_counts,
    })
    .unwrap_or_default()
}

fn data_point_count(data: &Option<pm::metric::Data>) -> usize {
    use pm::metric::Data as D;
    match data {
        None => 0,
        Some(D::Gauge(g)) => g.data_points.len(),
        Some(D::Sum(s)) => s.data_points.len(),
        Some(D::Histogram(h)) => h.data_points.len(),
        Some(D::ExponentialHistogram(h)) => h.data_points.len(),
        Some(D::Summary(s)) => s.data_points.len(),
    }
}

pub fn points(req: ExportMetricsServiceRequest, now: u64) -> Converted<MetricPoint> {
    use pm::metric::Data as D;
    use pm::number_data_point::Value as NV;

    let mut out = Converted::new();
    for rm in req.resource_metrics {
        let res = resource(rm.resource);
        for sm in rm.scope_metrics {
            let sc = scope(sm.scope);
            for metric in sm.metrics {
                if metric.name.is_empty() {
                    out.reject(data_point_count(&metric.data), || {
                        "metric has an empty name".to_owned()
                    });
                    continue;
                }
                let mut push = |kind: MetricKind,
                                temporality: Option<&'static str>,
                                monotonic: Option<bool>,
                                attributes: Attrs,
                                start_ns: u64,
                                time_ns: u64,
                                data: PointData,
                                ex: Vec<pm::Exemplar>| {
                    out.records.push(MetricPoint {
                        seq: 0,
                        received_ns: now,
                        resource: res.clone(),
                        scope: sc.clone(),
                        name: metric.name.clone(),
                        description: metric.description.clone(),
                        unit: metric.unit.clone(),
                        kind,
                        temporality,
                        monotonic,
                        attr_key: attr_key(&attributes),
                        attributes,
                        start_ns,
                        time_ns,
                        data,
                        exemplars: exemplars(ex),
                    });
                };
                let number = |v: Option<NV>| {
                    PointData::Number(v.map(|v| match v {
                        NV::AsDouble(d) => Number::Double(d),
                        NV::AsInt(i) => Number::Int(i),
                    }))
                };
                match metric.data {
                    None => {}
                    Some(D::Gauge(g)) => {
                        for p in g.data_points {
                            push(
                                MetricKind::Gauge,
                                None,
                                None,
                                attrs(p.attributes),
                                p.start_time_unix_nano,
                                p.time_unix_nano,
                                number(p.value),
                                p.exemplars,
                            );
                        }
                    }
                    Some(D::Sum(s)) => {
                        let t = temporality(s.aggregation_temporality);
                        for p in s.data_points {
                            push(
                                MetricKind::Sum,
                                t,
                                Some(s.is_monotonic),
                                attrs(p.attributes),
                                p.start_time_unix_nano,
                                p.time_unix_nano,
                                number(p.value),
                                p.exemplars,
                            );
                        }
                    }
                    Some(D::Histogram(h)) => {
                        let t = temporality(h.aggregation_temporality);
                        for p in h.data_points {
                            push(
                                MetricKind::Histogram,
                                t,
                                None,
                                attrs(p.attributes),
                                p.start_time_unix_nano,
                                p.time_unix_nano,
                                PointData::Histogram {
                                    count: p.count,
                                    sum: p.sum,
                                    min: p.min,
                                    max: p.max,
                                    bounds: p.explicit_bounds,
                                    counts: p.bucket_counts,
                                },
                                p.exemplars,
                            );
                        }
                    }
                    Some(D::ExponentialHistogram(h)) => {
                        let t = temporality(h.aggregation_temporality);
                        for p in h.data_points {
                            push(
                                MetricKind::ExponentialHistogram,
                                t,
                                None,
                                attrs(p.attributes),
                                p.start_time_unix_nano,
                                p.time_unix_nano,
                                PointData::ExpHistogram {
                                    count: p.count,
                                    sum: p.sum,
                                    min: p.min,
                                    max: p.max,
                                    scale: p.scale,
                                    zero_count: p.zero_count,
                                    zero_threshold: p.zero_threshold,
                                    positive: exp_buckets(p.positive),
                                    negative: exp_buckets(p.negative),
                                },
                                p.exemplars,
                            );
                        }
                    }
                    Some(D::Summary(s)) => {
                        for p in s.data_points {
                            push(
                                MetricKind::Summary,
                                None,
                                None,
                                attrs(p.attributes),
                                p.start_time_unix_nano,
                                p.time_unix_nano,
                                PointData::Summary {
                                    count: p.count,
                                    sum: p.sum,
                                    quantiles: p
                                        .quantile_values
                                        .into_iter()
                                        .map(|q| (q.quantile, q.value))
                                        .collect(),
                                },
                                Vec::new(),
                            );
                        }
                    }
                }
            }
        }
    }
    out
}
