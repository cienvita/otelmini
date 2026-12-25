//! The admin listener: health, counters and the JSON query API.

use crate::App;
use crate::query::{self, Params};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::Ordering;

pub type Pairs = Query<Vec<(String, String)>>;

pub const LOG_PARAMS: &[&str] = &[
    "service",
    "severity",
    "since",
    "until",
    "attr",
    "resource",
    "q",
    "regex",
    "trace_id",
    "span_id",
    "after_seq",
];
pub const SPAN_PARAMS: &[&str] = &[
    "service",
    "name",
    "kind",
    "status",
    "since",
    "until",
    "attr",
    "resource",
    "trace_id",
    "span_id",
    "after_seq",
    "min_duration",
    "max_duration",
];
pub const POINT_PARAMS: &[&str] = &[
    "service",
    "name",
    "since",
    "until",
    "attr",
    "resource",
    "after_seq",
];

const DEFAULT_LIMIT: usize = 100;

pub fn error(status: StatusCode, message: impl Into<String>) -> Response {
    (status, Json(json!({ "error": message.into() }))).into_response()
}

pub fn with(base: &[&'static str], extra: &[&'static str]) -> Vec<&'static str> {
    base.iter().chain(extra).copied().collect()
}

fn text(body: String) -> Response {
    (
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; charset=utf-8",
        )],
        body,
    )
        .into_response()
}

pub fn parse(pairs: Vec<(String, String)>, allowed: &[&str]) -> Result<Params, Response> {
    Params::parse(pairs, allowed).map_err(|e| error(StatusCode::BAD_REQUEST, e))
}

/// One page of `items`, oldest first. Without `after_seq` it is the most
/// recent `limit`. With it, it is the oldest `limit` after the cursor, so
/// a reader that passes `last_seq` back as `after_seq` misses nothing.
pub fn page<T>(
    items: &[Arc<T>],
    p: &Params,
    seq: impl Fn(&T) -> u64,
    to_json: impl Fn(&T) -> Value,
) -> Value {
    let total = items.len();
    let limit = p.limit.unwrap_or(DEFAULT_LIMIT).min(total);
    let shown = if p.after_seq.is_some() {
        &items[..limit]
    } else {
        &items[total - limit..]
    };
    // An empty page hands the cursor back unchanged.
    let last_seq = shown.last().map(|i| seq(i)).or(p.after_seq);
    let items: Vec<Value> = shown.iter().map(|i| to_json(i)).collect();
    json!({ "total": total, "returned": items.len(), "last_seq": last_seq, "items": items })
}

pub const DEFAULT_QUANTILES: &[f64] = &[0.5, 0.95, 0.99];

async fn health() -> Json<Value> {
    Json(json!({ "status": "ok" }))
}

/// 200 while both OTLP ports accept connections. They do not during a
/// `refuse` fault, while a port is being bound again after one, and
/// during shutdown.
async fn ready(State(app): State<Arc<App>>) -> Response {
    let grpc = app.grpc_ready.load(Ordering::Relaxed);
    let http = app.http_ready.load(Ordering::Relaxed);
    if grpc && http {
        return Json(json!({ "status": "ok" })).into_response();
    }
    let body = json!({ "status": "not ready", "grpc": grpc, "http": http });
    (StatusCode::SERVICE_UNAVAILABLE, Json(body)).into_response()
}

async fn stats(State(app): State<Arc<App>>) -> Json<Value> {
    let mut stats = app.store.stats();
    stats["fault"] = app.faults.current();
    stats["services"] = app.store.services(None);
    Json(stats)
}

async fn services(State(app): State<Arc<App>>, Query(pairs): Pairs) -> Response {
    let p = match parse(pairs, &["within"]) {
        Ok(p) => p,
        Err(r) => return r,
    };
    Json(app.store.services(p.within)).into_response()
}

async fn logs(State(app): State<Arc<App>>, Query(pairs): Pairs) -> Response {
    let p = match parse(pairs, &with(LOG_PARAMS, &["limit", "format"])) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let items = app.store.logs(|l| p.log(l));
    if p.text {
        // The same page as JSON would give, one record per line.
        let page = page(&items, &p, |l| l.seq, |l| json!(query::log_line(l)));
        let lines: Vec<&str> = page["items"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        return text(lines.join("\n") + "\n");
    }
    Json(page(&items, &p, |l| l.seq, |l| l.to_json())).into_response()
}

/// Logs grouped by message pattern, most frequent first.
async fn log_patterns(State(app): State<Arc<App>>, Query(pairs): Pairs) -> Response {
    let p = match parse(pairs, &with(LOG_PARAMS, &["limit"])) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let mut items = query::log_patterns(&app.store.logs(|l| p.log(l)));
    let total = items.len();
    items.truncate(p.limit.unwrap_or(DEFAULT_LIMIT));
    Json(json!({ "total": total, "returned": items.len(), "items": items })).into_response()
}

async fn spans(State(app): State<Arc<App>>, Query(pairs): Pairs) -> Response {
    let p = match parse(pairs, &with(SPAN_PARAMS, &["limit"])) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let items = app.store.spans(|s| p.span(s));
    Json(page(&items, &p, |s| s.seq, |s| s.to_json())).into_response()
}

/// Traces that have at least one span matching the filters, newest first.
/// The summary of each is built from all of its spans.
async fn traces(State(app): State<Arc<App>>, Query(pairs): Pairs) -> Response {
    let p = match parse(pairs, &with(SPAN_PARAMS, &["limit", "sort"])) {
        Ok(p) => p,
        Err(r) => return r,
    };
    // Status and duration are properties of the whole trace here, so
    // they are applied to the summary and not to single spans.
    let status = p.status.clone();
    let whole = Params {
        min_duration: p.min_duration,
        max_duration: p.max_duration,
        ..Params::default()
    };
    let p = Params {
        status: None,
        min_duration: None,
        max_duration: None,
        ..p
    };
    let ids: std::collections::HashSet<String> = app
        .store
        .spans(|s| p.span(s))
        .iter()
        .map(|s| s.trace_id.clone())
        .collect();
    let all = app.store.spans(|s| ids.contains(&s.trace_id));
    let mut items = query::trace_summaries(&all);
    if let Some(status) = status {
        items.retain(|t| t["status"] == status.as_str());
    }
    let sort = match p.sort_by(&["start", "duration"]) {
        Ok(s) => s,
        Err(e) => return error(StatusCode::BAD_REQUEST, e),
    };
    let duration_ms = |t: &Value| t["duration_ms"].as_f64().unwrap_or(0.0);
    items.retain(|t| whole.duration_ok(std::time::Duration::from_secs_f64(duration_ms(t) / 1e3)));
    if sort == "duration" {
        items.sort_by(|a, b| duration_ms(b).total_cmp(&duration_ms(a)));
    }
    let total = items.len();
    items.truncate(p.limit.unwrap_or(DEFAULT_LIMIT));
    Json(json!({ "total": total, "returned": items.len(), "items": items })).into_response()
}

/// Spans far above the usual duration of their operation.
async fn slow_spans(State(app): State<Arc<App>>, Query(pairs): Pairs) -> Response {
    let p = match parse(pairs, &with(SPAN_PARAMS, &["limit", "factor"])) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let factor = p.factor.unwrap_or(3.0);
    if !factor.is_finite() || factor <= 1.0 {
        return error(StatusCode::BAD_REQUEST, "factor must be above 1");
    }
    let mut items = query::slow_spans(&app.store.spans(|s| p.span(s)), factor);
    let total = items.len();
    items.truncate(p.limit.unwrap_or(DEFAULT_LIMIT));
    Json(json!({ "total": total, "returned": items.len(), "items": items })).into_response()
}

/// Attribute keys and their common values for one signal.
async fn attributes(State(app): State<Arc<App>>, Query(pairs): Pairs) -> Response {
    let signal = pairs
        .iter()
        .find(|(k, _)| k == "signal")
        .map(|(_, v)| v.clone())
        .unwrap_or_default();
    let base = match signal.as_str() {
        "logs" => LOG_PARAMS,
        "traces" | "spans" => SPAN_PARAMS,
        "metrics" => POINT_PARAMS,
        _ => {
            return error(
                StatusCode::BAD_REQUEST,
                "signal is required: logs, traces or metrics",
            );
        }
    };
    let p = match parse(pairs, &with(base, &["signal", "limit"])) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let top = p.limit.unwrap_or(5);
    let (records, own, resource) = match signal.as_str() {
        "logs" => {
            let items = app.store.logs(|l| p.log(l));
            (
                items.len(),
                query::attribute_summary(items.iter().map(|l| &l.attributes), top),
                query::attribute_summary(items.iter().map(|l| &l.resource.attributes), top),
            )
        }
        "metrics" => {
            let items = app.store.points(|m| p.point(m));
            (
                items.len(),
                query::attribute_summary(items.iter().map(|m| &m.attributes), top),
                query::attribute_summary(items.iter().map(|m| &m.resource.attributes), top),
            )
        }
        _ => {
            let items = app.store.spans(|s| p.span(s));
            (
                items.len(),
                query::attribute_summary(items.iter().map(|s| &s.attributes), top),
                query::attribute_summary(items.iter().map(|s| &s.resource.attributes), top),
            )
        }
    };
    Json(json!({ "records": records, "attributes": own, "resource": resource })).into_response()
}

/// Exceptions grouped by type and message.
async fn exceptions(State(app): State<Arc<App>>, Query(pairs): Pairs) -> Response {
    let p = match parse(pairs, &["service", "since", "until", "limit", "format"]) {
        Ok(p) => p,
        Err(r) => return r,
    };
    // Spans are picked by service only: the time range is about when
    // the exception happened, not when its span began.
    let any_time = Params {
        service: p.service.clone(),
        ..Params::default()
    };
    let mut items = query::exceptions(
        &app.store.spans(|s| any_time.span(s)),
        &app.store.logs(|l| p.log(l)),
        |at| p.since.is_none_or(|t| at >= t) && p.until.is_none_or(|t| at <= t),
    );
    let total = items.len();
    items.truncate(p.limit.unwrap_or(DEFAULT_LIMIT));
    if p.text {
        return text(query::exceptions_text(&items));
    }
    Json(json!({ "total": total, "returned": items.len(), "items": items })).into_response()
}

/// What is new since a sequence number.
async fn diff(State(app): State<Arc<App>>, Query(pairs): Pairs) -> Response {
    let p = match parse(pairs, &["after_seq", "service", "limit", "format"]) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let Some(after) = p.after_seq else {
        return error(
            StatusCode::BAD_REQUEST,
            "after_seq is required: the last_seq of an earlier answer",
        );
    };
    // The cursor splits the records here, so it must not filter them.
    let p = Params {
        after_seq: None,
        ..p
    };
    // One snapshot, so the cursor handed back covers what was compared
    // and nothing that arrived while comparing.
    let (mut logs, mut spans, mut points, seq) = app.store.snapshot();
    logs.retain(|l| p.log(l));
    spans.retain(|s| p.span(s));
    points.retain(|m| p.point(m));
    let mut out = query::diff(&logs, &spans, &points, after, p.limit.unwrap_or(20));
    out["last_seq"] = json!(seq);
    if p.text {
        return text(query::diff_text(&out));
    }
    Json(out).into_response()
}

/// Which service calls which, from the spans in the time range.
async fn graph(State(app): State<Arc<App>>, Query(pairs): Pairs) -> Response {
    let p = match parse(pairs, &["since", "until"]) {
        Ok(p) => p,
        Err(r) => return r,
    };
    Json(query::service_graph(&app.store.spans(|s| p.span(s)))).into_response()
}

/// Span statistics per operation.
async fn operations(State(app): State<Arc<App>>, Query(pairs): Pairs) -> Response {
    let p = match parse(pairs, &with(SPAN_PARAMS, &["limit", "sort"])) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let sort = match p.sort_by(&["name", "count", "errors", "duration"]) {
        Ok(s) => s,
        Err(e) => return error(StatusCode::BAD_REQUEST, e),
    };
    let mut items = query::operations(&app.store.spans(|s| p.span(s)), sort);
    let total = items.len();
    items.truncate(p.limit.unwrap_or(DEFAULT_LIMIT));
    Json(json!({ "total": total, "returned": items.len(), "items": items })).into_response()
}

async fn trace(
    State(app): State<Arc<App>>,
    Path(id): Path<String>,
    Query(pairs): Pairs,
) -> Response {
    let p = match parse(pairs, &["format"]) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let id = id.to_lowercase();
    let mut spans = app.store.spans(|s| s.trace_id == id);
    if spans.is_empty() {
        return error(StatusCode::NOT_FOUND, format!("no spans for trace {id}"));
    }
    spans.sort_by_key(|s| s.start_ns);
    let mut out = query::trace_summaries(&spans)
        .into_iter()
        .next()
        .unwrap_or_else(|| json!({}));
    out["tree"] = query::trace_tree(&spans);
    out["spans"] = spans.iter().map(|s| s.to_json()).collect();
    // What was logged inside the trace, in time order.
    let mut logs = app.store.logs(|l| l.trace_id == id);
    logs.sort_by_key(|l| l.effective_time());
    if p.text {
        let mut body = format!(
            "trace {id} {} {:.1}ms spans={} errors={}\n",
            out["status"].as_str().unwrap_or(""),
            out["duration_ms"].as_f64().unwrap_or(0.0),
            out["span_count"],
            out["error_count"],
        );
        body.push_str(&query::tree_text(&out["tree"]));
        if !logs.is_empty() {
            body.push_str("logs:\n");
        }
        for l in &logs {
            body.push_str(&query::log_line(l));
            body.push('\n');
        }
        return text(body);
    }
    out["logs"] = logs.iter().map(|l| l.to_json()).collect();
    Json(out).into_response()
}

/// Counts per service and the most recent errors, for a first look.
async fn overview(State(app): State<Arc<App>>, Query(pairs): Pairs) -> Response {
    let p = match parse(pairs, &["service", "since", "until", "limit", "format"]) {
        Ok(p) => p,
        Err(r) => return r,
    };
    // One snapshot, so `last_seq` is a cursor for exactly what is
    // summarised here.
    let (mut logs, all_spans, mut points, seq) = app.store.snapshot();
    logs.retain(|l| p.log(l));
    points.retain(|m| p.point(m));
    let spans: Vec<_> = all_spans.iter().filter(|s| p.span(s)).cloned().collect();
    let ids: std::collections::HashSet<&str> = spans.iter().map(|s| s.trace_id.as_str()).collect();
    let whole: Vec<_> = all_spans
        .iter()
        .filter(|s| ids.contains(s.trace_id.as_str()))
        .cloned()
        .collect();
    let mut out = query::overview(&logs, &spans, &points, &whole, p.limit.unwrap_or(5));
    let stats = app.store.stats();
    let mut rejected = serde_json::Map::new();
    if let Some(signals) = stats["signals"].as_object() {
        for (signal, s) in signals {
            rejected.insert(
                signal.clone(),
                json!({
                    "requests": s["total"]["rejected_requests"],
                    "records": s["total"]["records_rejected"],
                }),
            );
        }
    }
    out["rejected"] = Value::Object(rejected);
    out["fault"] = app.faults.current();
    out["last_seq"] = json!(seq);
    if p.text {
        return text(query::overview_text(&out));
    }
    Json(out).into_response()
}

async fn metrics(State(app): State<Arc<App>>, Query(pairs): Pairs) -> Response {
    let p = match parse(pairs, POINT_PARAMS) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let items = query::metric_list(&app.store.points(|m| p.point(m)));
    Json(json!({ "total": items.len(), "items": items })).into_response()
}

/// The latest value of every series, flat.
async fn metric_values(State(app): State<Arc<App>>, Query(pairs): Pairs) -> Response {
    let p = match parse(pairs, &with(POINT_PARAMS, &["quantile", "format"])) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let quantiles = if p.quantiles.is_empty() {
        DEFAULT_QUANTILES.to_vec()
    } else {
        p.quantiles.clone()
    };
    let items = query::metric_values(&app.store.points(|m| p.point(m)), &quantiles);
    if p.text {
        let lines: Vec<String> = items.iter().map(query::value_line).collect();
        return text(lines.join("\n") + "\n");
    }
    Json(json!({ "total": items.len(), "items": items })).into_response()
}

async fn series(State(app): State<Arc<App>>, Query(pairs): Pairs) -> Response {
    let p = match parse(pairs, &with(POINT_PARAMS, &["quantile", "points"])) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let quantiles = if p.quantiles.is_empty() {
        DEFAULT_QUANTILES.to_vec()
    } else {
        p.quantiles.clone()
    };
    let points = app.store.points(|m| p.point(m));
    let items = query::series_list(&points, &quantiles, p.points.unwrap_or(DEFAULT_LIMIT));
    Json(json!({ "total": items.len(), "items": items })).into_response()
}

/// The page for people: one file, compiled in, that reads this API.
async fn ui() -> Response {
    use axum::http::header;
    (
        [
            (header::CONTENT_TYPE, "text/html; charset=utf-8"),
            // The page shows telemetry, which is untrusted text: allow
            // only what is in the file itself and requests back here.
            (
                header::CONTENT_SECURITY_POLICY,
                "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; \
                 connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'",
            ),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        include_str!("ui.html"),
    )
        .into_response()
}

pub fn router(app: Arc<App>) -> Router {
    Router::new()
        .route("/", get(ui))
        .route("/healthz", get(health))
        .route("/readyz", get(ready))
        .route("/api/stats", get(stats))
        .route("/api/overview", get(overview))
        .route("/api/services", get(services))
        .route("/api/logs", get(logs))
        .route("/api/logs/patterns", get(log_patterns))
        .route("/api/spans", get(spans))
        .route("/api/traces", get(traces))
        .route("/api/traces/{trace_id}", get(trace))
        .route("/api/operations", get(operations))
        .route("/api/graph", get(graph))
        .route("/api/diff", get(diff))
        .route("/api/spans/slow", get(slow_spans))
        .route("/api/attributes", get(attributes))
        .route("/api/exceptions", get(exceptions))
        .route("/api/metrics", get(metrics))
        .route("/api/metrics/values", get(metric_values))
        .route("/api/series", get(series))
        .with_state(app)
}
