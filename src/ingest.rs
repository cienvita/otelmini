//! Storing one decoded export request. Shared by the HTTP and gRPC
//! listeners, so both count and reject the same way.

use crate::App;
use crate::convert;
use crate::model::now_ns;
use crate::store::Signal;
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsPartialSuccess, ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsPartialSuccess, ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTracePartialSuccess, ExportTraceServiceRequest, ExportTraceServiceResponse,
};

fn account(
    app: &App,
    signal: Signal,
    sender: &str,
    bytes: usize,
    accepted: usize,
    rejected: i64,
    reason: &str,
) {
    app.store
        .record_request(signal, sender, bytes, accepted, rejected);
    if rejected > 0 {
        app.store.log_rejection(serde_json::json!({
            "signal": signal.as_str(),
            "sender": sender,
            "partial": true,
            "records_accepted": accepted,
            "records_rejected": rejected,
            "reason": reason,
        }));
        tracing::warn!(
            signal = signal.as_str(),
            sender,
            accepted,
            rejected,
            reason,
            "records rejected"
        );
    }
}

pub fn logs(
    app: &App,
    sender: &str,
    bytes: usize,
    req: ExportLogsServiceRequest,
) -> ExportLogsServiceResponse {
    let c = convert::logs(req, now_ns());
    account(
        app,
        Signal::Logs,
        sender,
        bytes,
        c.records.len(),
        c.rejected,
        &c.reason,
    );
    app.store.add_logs(c.records);
    ExportLogsServiceResponse {
        partial_success: (c.rejected > 0).then_some(ExportLogsPartialSuccess {
            rejected_log_records: c.rejected,
            error_message: c.reason,
        }),
    }
}

pub fn metrics(
    app: &App,
    sender: &str,
    bytes: usize,
    req: ExportMetricsServiceRequest,
) -> ExportMetricsServiceResponse {
    let c = convert::points(req, now_ns());
    account(
        app,
        Signal::Metrics,
        sender,
        bytes,
        c.records.len(),
        c.rejected,
        &c.reason,
    );
    app.store.add_points(c.records);
    ExportMetricsServiceResponse {
        partial_success: (c.rejected > 0).then_some(ExportMetricsPartialSuccess {
            rejected_data_points: c.rejected,
            error_message: c.reason,
        }),
    }
}

pub fn traces(
    app: &App,
    sender: &str,
    bytes: usize,
    req: ExportTraceServiceRequest,
) -> ExportTraceServiceResponse {
    let c = convert::spans(req, now_ns());
    account(
        app,
        Signal::Traces,
        sender,
        bytes,
        c.records.len(),
        c.rejected,
        &c.reason,
    );
    app.store.add_spans(c.records);
    ExportTraceServiceResponse {
        partial_success: (c.rejected > 0).then_some(ExportTracePartialSuccess {
            rejected_spans: c.rejected,
            error_message: c.reason,
        }),
    }
}
