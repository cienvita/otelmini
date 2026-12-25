//! OTLP/gRPC: the three Export services, plain text, with gzip.

use crate::serve::Peer;
use crate::store::Signal;
use crate::{App, ingest};
use axum::extract::{Request as HttpRequest, State};
use axum::middleware::Next;
use axum::response::Response as HttpResponse;
use axum::{Extension, Router};
use opentelemetry_proto::tonic::collector::logs::v1::logs_service_server::{
    LogsService, LogsServiceServer,
};
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_server::{
    MetricsService, MetricsServiceServer,
};
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use opentelemetry_proto::tonic::collector::trace::v1::trace_service_server::{
    TraceService, TraceServiceServer,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use prost::Message;
use std::sync::Arc;
use tonic::codec::CompressionEncoding::Gzip;
use tonic::service::Routes;
use tonic::{Request, Response, Status};

#[derive(Clone)]
struct Svc {
    app: Arc<App>,
}

impl Svc {
    /// Splits a request into sender, message and message size, refusing a
    /// message over `max_body_bytes`.
    ///
    /// tonic limits the decoded message only, which is the decompressed
    /// limit. The size of a gzip message as sent is not visible here;
    /// `account` limits that on the body.
    fn unpack<T: Message>(&self, request: Request<T>) -> Result<(String, T, usize), Status> {
        let sender = request
            .extensions()
            .get::<Peer>()
            .map(Peer::sender)
            .unwrap_or_else(|| "unknown".to_owned());
        let gzip = request
            .metadata()
            .get("grpc-encoding")
            .is_some_and(|v| v.as_bytes() == b"gzip");
        let req = request.into_inner();
        let bytes = req.encoded_len();
        let max = self.app.limits.max_body_bytes;
        if !gzip && bytes > max {
            return Err(Status::resource_exhausted(format!(
                "message of {bytes} bytes is larger than {max} bytes"
            )));
        }
        Ok((sender, req, bytes))
    }
}

#[tonic::async_trait]
impl LogsService for Svc {
    async fn export(
        &self,
        request: Request<ExportLogsServiceRequest>,
    ) -> Result<Response<ExportLogsServiceResponse>, Status> {
        let (sender, req, bytes) = self.unpack(request)?;
        Ok(Response::new(ingest::logs(&self.app, &sender, bytes, req)))
    }
}

#[tonic::async_trait]
impl MetricsService for Svc {
    async fn export(
        &self,
        request: Request<ExportMetricsServiceRequest>,
    ) -> Result<Response<ExportMetricsServiceResponse>, Status> {
        let (sender, req, bytes) = self.unpack(request)?;
        Ok(Response::new(ingest::metrics(
            &self.app, &sender, bytes, req,
        )))
    }
}

#[tonic::async_trait]
impl TraceService for Svc {
    async fn export(
        &self,
        request: Request<ExportTraceServiceRequest>,
    ) -> Result<Response<ExportTraceServiceResponse>, Status> {
        let (sender, req, bytes) = self.unpack(request)?;
        Ok(Response::new(ingest::traces(
            &self.app, &sender, bytes, req,
        )))
    }
}

/// Counts compressed requests, which only the request headers show.
///
/// tonic answers a request it cannot decode, or one over the decompressed
/// size limit, before the service is called, and the service refuses one
/// over the body limit. Either answer carries its status in the response
/// headers, which is where this counts and logs it.
async fn account(
    State(app): State<Arc<App>>,
    Extension(peer): Extension<Peer>,
    req: HttpRequest,
    next: Next,
) -> HttpResponse {
    let path = req.uri().path().to_owned();
    let signal = Signal::from_path(&path);
    let sender = peer.sender();
    let gzip = req
        .headers()
        .get("grpc-encoding")
        .is_some_and(|v| v.as_bytes() == b"gzip");
    if let (Some(signal), true) = (signal, gzip) {
        app.store.record_compressed(signal, &sender);
    }
    // The service sees a gzip message only after decompression, so its
    // size as sent is limited here, on the body. 5 bytes are the gRPC
    // message header.
    let req = if gzip {
        let max = app.limits.max_body_bytes.saturating_add(5);
        req.map(|b| axum::body::Body::new(http_body_util::Limited::new(b, max)))
    } else {
        req
    };
    let mut resp = next.run(req).await;
    // tonic reports a body cut off by the limit above as UNKNOWN.
    let over_limit = gzip
        && resp.headers().get("grpc-status").is_some_and(|v| v == "2")
        && resp
            .headers()
            .get("grpc-message")
            .and_then(|v| v.to_str().ok())
            // The message is percent encoded on the wire.
            .is_some_and(|m| m.replace("%20", " ").contains("length limit exceeded"));
    if over_limit {
        let max = app.limits.max_body_bytes;
        let status =
            Status::resource_exhausted(format!("compressed message is larger than {max} bytes"));
        let (parts, body) = status.into_http::<tonic::body::Body>().into_parts();
        resp = HttpResponse::from_parts(parts, axum::body::Body::new(body));
    }
    let header = |name: &str| {
        resp.headers()
            .get(name)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_owned()
    };
    let code = header("grpc-status");
    if code.is_empty() || code == "0" {
        return resp;
    }
    let reason = header("grpc-message");
    if let Some(signal) = signal {
        // 13 is INTERNAL, which tonic uses for a body it could not
        // decompress or decode. Size limits are 8 and 11.
        let decode_error = code == "13";
        app.store
            .record_rejected_request(signal, &sender, 0, decode_error);
    }
    app.store.log_rejection(serde_json::json!({
        "signal": signal.map(Signal::as_str),
        "transport": "grpc",
        "sender": sender,
        "grpc_status": code,
        "reason": reason,
    }));
    tracing::warn!(
        signal = signal.map(Signal::as_str).unwrap_or("unknown"),
        transport = "grpc",
        sender,
        path,
        grpc_status = code,
        reason,
        "request rejected"
    );
    resp
}

pub fn router(app: Arc<App>) -> Router {
    let max = app.limits.max_decompressed_bytes;
    let svc = Svc { app: app.clone() };
    let logs = LogsServiceServer::new(svc.clone())
        .accept_compressed(Gzip)
        .send_compressed(Gzip)
        .max_decoding_message_size(max);
    let metrics = MetricsServiceServer::new(svc.clone())
        .accept_compressed(Gzip)
        .send_compressed(Gzip)
        .max_decoding_message_size(max);
    let traces = TraceServiceServer::new(svc)
        .accept_compressed(Gzip)
        .send_compressed(Gzip)
        .max_decoding_message_size(max);
    Routes::new(logs)
        .add_service(metrics)
        .add_service(traces)
        .into_axum_router()
        .layer(axum::middleware::from_fn_with_state(app, account))
}
