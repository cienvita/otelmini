//! Test hooks on the admin listener: fault modes, reset, and waiting for
//! records to arrive.

use crate::App;
use crate::api::{LOG_PARAMS, POINT_PARAMS, Pairs, SPAN_PARAMS, error, page, parse, with};
use crate::fault::FaultSpec;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Longest `/api/wait` timeout. It also keeps the deadline arithmetic
/// from overflowing on an absurd value.
const MAX_WAIT: Duration = Duration::from_secs(3600);

async fn get_fault(State(app): State<Arc<App>>) -> Json<Value> {
    Json(app.faults.current())
}

async fn set_fault(State(app): State<Arc<App>>, body: String) -> Response {
    let spec: FaultSpec = match serde_json::from_str(&body) {
        Ok(s) => s,
        Err(e) => {
            return error(
                StatusCode::BAD_REQUEST,
                format!(
                    "bad fault: {e}. mode is one of none, refuse, hang, slow (delay_ms), \
                     close, status (status, retry_after_s), redirect (location, status); \
                     times, signal (logs, metrics, traces) and per_signal are optional"
                ),
            );
        }
    };
    match app.faults.set(spec) {
        Ok(()) => {
            let current = app.faults.current();
            tracing::info!(fault = %current, "fault mode set");
            Json(current).into_response()
        }
        Err(e) => error(StatusCode::BAD_REQUEST, e),
    }
}

async fn clear_fault(State(app): State<Arc<App>>) -> Json<Value> {
    app.faults.clear();
    tracing::info!("fault mode cleared");
    Json(app.faults.current())
}

/// Clears stored records, counters and last-seen times, and the fault mode.
async fn reset(State(app): State<Arc<App>>) -> Json<Value> {
    app.faults.clear();
    app.store.reset();
    tracing::info!("reset");
    Json(json!({ "status": "reset" }))
}

/// Returns once `count` records matching the filters are stored, or 408
/// when `timeout` passes first. Either way the answer carries the records
/// that matched, as the query endpoint of that signal would page them.
async fn wait(State(app): State<Arc<App>>, Query(pairs): Pairs) -> Response {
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
    let p = match parse(pairs, &with(base, &["signal", "count", "timeout", "limit"])) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let want = p.count.unwrap_or(1);
    let timeout = p.timeout.unwrap_or(Duration::from_secs(10)).min(MAX_WAIT);
    let started = Instant::now();
    let deadline = tokio::time::Instant::now() + timeout;
    // Subscribing before the first count means an insert between the
    // count and the wait still wakes this up.
    let mut changed = app.store.subscribe();
    loop {
        let have = match signal.as_str() {
            "logs" => app.store.count_logs(|l| p.log(l)),
            "metrics" => app.store.count_points(|m| p.point(m)),
            _ => app.store.count_spans(|s| p.span(s)),
        };
        let body = |matched: bool| {
            let mut out = match signal.as_str() {
                "logs" => page(
                    &app.store.logs(|l| p.log(l)),
                    &p,
                    |l| l.seq,
                    |l| l.to_json(),
                ),
                "metrics" => page(
                    &app.store.points(|m| p.point(m)),
                    &p,
                    |m| m.seq,
                    |m| m.to_flat_json(),
                ),
                _ => page(
                    &app.store.spans(|s| p.span(s)),
                    &p,
                    |s| s.seq,
                    |s| s.to_json(),
                ),
            };
            out["matched"] = json!(matched);
            out["count"] = json!(have);
            out["wanted"] = json!(want);
            out["elapsed_ms"] = json!(started.elapsed().as_millis() as u64);
            Json(out)
        };
        if have >= want {
            return body(true).into_response();
        }
        match tokio::time::timeout_at(deadline, changed.changed()).await {
            Ok(Ok(())) => {}
            _ => return (StatusCode::REQUEST_TIMEOUT, body(false)).into_response(),
        }
    }
}

/// One assertion: the number of records matching the filters is within
/// `min..=max`, and for metrics the latest value of every matching
/// series is within `value_min..=value_max`. 200 when it holds, 417
/// with the reasons when it does not.
async fn expect(State(app): State<Arc<App>>, Query(pairs): Pairs) -> Response {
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
    let extra = ["signal", "min", "max", "value_min", "value_max", "limit"];
    let p = match parse(pairs, &with(base, &extra)) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let on_values = p.value_min.is_some() || p.value_max.is_some();
    if on_values && signal != "metrics" {
        return error(
            StatusCode::BAD_REQUEST,
            "value_min and value_max apply to signal=metrics",
        );
    }
    // With no bound given, the expectation is that something matches.
    let min = p.min.unwrap_or(usize::from(p.max.is_none()));
    let p = crate::query::Params {
        limit: Some(p.limit.unwrap_or(5)),
        ..p
    };
    // Only a metric assertion needs the points.
    let points = if signal == "metrics" {
        app.store.points(|m| p.point(m))
    } else {
        Vec::new()
    };
    let mut out = match signal.as_str() {
        "logs" => page(
            &app.store.logs(|l| p.log(l)),
            &p,
            |l| l.seq,
            |l| l.to_json(),
        ),
        "metrics" => page(&points, &p, |m| m.seq, |m| m.to_flat_json()),
        _ => page(
            &app.store.spans(|s| p.span(s)),
            &p,
            |s| s.seq,
            |s| s.to_json(),
        ),
    };
    let count = out["total"].as_u64().unwrap_or(0) as usize;
    let mut failures = Vec::new();
    if count < min {
        failures.push(format!("{count} matched, expected at least {min}"));
    }
    if let Some(max) = p.max.filter(|max| count > *max) {
        failures.push(format!("{count} matched, expected at most {max}"));
    }
    if on_values {
        for v in crate::query::metric_values(&points, &[]) {
            use std::cmp::Ordering::{Greater, Less};
            let name = crate::query::series_label(&v);
            let value = &v["value"];
            if !value.is_number() {
                failures.push(format!("{name} has no single value to compare"));
                continue;
            }
            let below = p.value_min.is_some_and(|b| b.compare(value) == Some(Less));
            let above = p
                .value_max
                .is_some_and(|b| b.compare(value) == Some(Greater));
            if below || above {
                failures.push(format!("{name} is {value}"));
            }
        }
    }
    let pass = failures.is_empty();
    out["pass"] = json!(pass);
    out["count"] = json!(count);
    out["failures"] = json!(failures);
    let status = if pass {
        StatusCode::OK
    } else {
        StatusCode::EXPECTATION_FAILED
    };
    (status, Json(out)).into_response()
}

pub fn router(app: Arc<App>) -> Router {
    Router::new()
        .route(
            "/api/fault",
            get(get_fault)
                .put(set_fault)
                .post(set_fault)
                .delete(clear_fault),
        )
        .route("/api/reset", post(reset))
        .route("/api/wait", get(wait))
        .route("/api/expect", get(expect))
        .with_state(app)
}
