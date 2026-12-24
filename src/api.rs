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

pub type Pairs = Query<Vec<(String, String)>>;

pub const LOG_PARAMS: &[&str] = &[
    "service",
    "severity",
    "since",
    "until",
    "attr",
    "resource",
    "q",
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

pub fn parse(pairs: Vec<(String, String)>, allowed: &[&str]) -> Result<Params, Response> {
    Params::parse(pairs, allowed).map_err(|e| error(StatusCode::BAD_REQUEST, e))
}

/// The most recent `limit` of `items`, oldest first.
fn page(items: Vec<Value>, limit: Option<usize>) -> Response {
    let total = items.len();
    let limit = limit.unwrap_or(DEFAULT_LIMIT);
    let items: Vec<Value> = items
        .into_iter()
        .skip(total.saturating_sub(limit))
        .collect();
    // A cursor for the next call: pass it back as after_seq.
    let last_seq = items.last().map(|i| i["seq"].clone());
    Json(json!({ "total": total, "returned": items.len(), "last_seq": last_seq, "items": items }))
        .into_response()
}

async fn health() -> Json<Value> {
    Json(json!({ "status": "ok" }))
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
    let p = match parse(pairs, &with(LOG_PARAMS, &["limit"])) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let items = app.store.logs(|l| p.log(l));
    page(items.iter().map(|l| l.to_json()).collect(), p.limit)
}

async fn spans(State(app): State<Arc<App>>, Query(pairs): Pairs) -> Response {
    let p = match parse(pairs, &with(SPAN_PARAMS, &["limit"])) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let items = app.store.spans(|s| p.span(s));
    page(items.iter().map(|s| s.to_json()).collect(), p.limit)
}

/// Traces that have at least one span matching the filters, newest first.
/// The summary of each is built from all of its spans.
async fn traces(State(app): State<Arc<App>>, Query(pairs): Pairs) -> Response {
    let p = match parse(pairs, &with(SPAN_PARAMS, &["limit"])) {
        Ok(p) => p,
        Err(r) => return r,
    };
    // Status is a property of the whole trace here, so it is applied to
    // the summary and not to single spans.
    let status = p.status.clone();
    let p = Params { status: None, ..p };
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
    let total = items.len();
    items.truncate(p.limit.unwrap_or(DEFAULT_LIMIT));
    Json(json!({ "total": total, "returned": items.len(), "items": items })).into_response()
}

async fn trace(State(app): State<Arc<App>>, Path(id): Path<String>) -> Response {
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
    out["spans"] = spans.iter().map(|s| s.to_json()).collect();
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

async fn series(State(app): State<Arc<App>>, Query(pairs): Pairs) -> Response {
    let p = match parse(pairs, &with(POINT_PARAMS, &["quantile", "points"])) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let quantiles = if p.quantiles.is_empty() {
        vec![0.5, 0.95, 0.99]
    } else {
        p.quantiles.clone()
    };
    let points = app.store.points(|m| p.point(m));
    let items = query::series_list(&points, &quantiles, p.points.unwrap_or(DEFAULT_LIMIT));
    Json(json!({ "total": items.len(), "items": items })).into_response()
}

pub fn router(app: Arc<App>) -> Router {
    Router::new()
        .route("/healthz", get(health))
        .route("/readyz", get(health))
        .route("/api/stats", get(stats))
        .route("/api/services", get(services))
        .route("/api/logs", get(logs))
        .route("/api/spans", get(spans))
        .route("/api/traces", get(traces))
        .route("/api/traces/{trace_id}", get(trace))
        .route("/api/metrics", get(metrics))
        .route("/api/series", get(series))
        .with_state(app)
}
