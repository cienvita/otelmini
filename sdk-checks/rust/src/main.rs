//! Sends one fixed scenario to an OTLP endpoint with the OpenTelemetry Rust
//! SDK. Usage: sdk-check <grpc|http> <host:port>

use opentelemetry::logs::{AnyValue, LogRecord, Logger, LoggerProvider, Severity};
use opentelemetry::metrics::MeterProvider;
use opentelemetry::trace::{Span, SpanKind, Status, TraceContextExt, Tracer, TracerProvider};
use opentelemetry::{Context, KeyValue};
use opentelemetry_otlp::{
    Compression, LogExporter, MetricExporter, SpanExporter, WithExportConfig, WithHttpConfig,
    WithTonicConfig,
};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::logs::SdkLoggerProvider;
use opentelemetry_sdk::metrics::{Aggregation, Instrument, SdkMeterProvider, Stream};
use opentelemetry_sdk::trace::SdkTracerProvider;

type Error = Box<dyn std::error::Error>;

#[tokio::main]
async fn main() -> Result<(), Error> {
    let args: Vec<String> = std::env::args().collect();
    let (grpc, addr) = match args.as_slice() {
        [_, t, addr] if t == "grpc" || t == "http" => (t == "grpc", addr.clone()),
        _ => return Err("usage: sdk-check <grpc|http> <host:port>".into()),
    };
    let service = if grpc { "rust-grpc" } else { "rust-http" };
    let resource = Resource::builder()
        .with_service_name(service)
        .with_attribute(KeyValue::new("service.version", "1.2.3"))
        .build();
    let url = |path: &str| format!("http://{addr}{path}");

    let (spans, metrics, logs) = if grpc {
        (
            SpanExporter::builder()
                .with_tonic()
                .with_endpoint(url(""))
                .with_compression(Compression::Gzip)
                .build()?,
            MetricExporter::builder()
                .with_tonic()
                .with_endpoint(url(""))
                .with_compression(Compression::Gzip)
                .build()?,
            LogExporter::builder()
                .with_tonic()
                .with_endpoint(url(""))
                .with_compression(Compression::Gzip)
                .build()?,
        )
    } else {
        (
            SpanExporter::builder()
                .with_http()
                .with_endpoint(url("/v1/traces"))
                .with_compression(Compression::Gzip)
                .build()?,
            MetricExporter::builder()
                .with_http()
                .with_endpoint(url("/v1/metrics"))
                .with_compression(Compression::Gzip)
                .build()?,
            LogExporter::builder()
                .with_http()
                .with_endpoint(url("/v1/logs"))
                .with_compression(Compression::Gzip)
                .build()?,
        )
    };

    let tracers = SdkTracerProvider::builder()
        .with_resource(resource.clone())
        .with_batch_exporter(spans)
        .build();
    let meters = SdkMeterProvider::builder()
        .with_resource(resource.clone())
        .with_periodic_exporter(metrics)
        .with_view(|i: &Instrument| {
            if i.name() != "payload" {
                return None;
            }
            Stream::builder()
                .with_aggregation(Aggregation::Base2ExponentialHistogram {
                    max_size: 160,
                    max_scale: 20,
                    record_min_max: true,
                })
                .build()
                .ok()
        })
        .build();
    let loggers = SdkLoggerProvider::builder()
        .with_resource(resource)
        .with_batch_exporter(logs)
        .build();

    let tracer = tracers.tracer("check");
    let meter = meters.meter("check");
    let logger = loggers.logger("check");

    let requests = meter.u64_counter("requests").build();
    let latency = meter.f64_histogram("latency").with_unit("ms").build();
    let payload = meter.f64_histogram("payload").with_unit("By").build();
    let _queue = meter
        .i64_observable_gauge("queue_depth")
        .with_callback(|o| o.observe(7, &[]))
        .build();

    let emit = |severity: Severity, text: &'static str, body: &'static str| {
        let mut record = logger.create_log_record();
        record.set_severity_number(severity);
        record.set_severity_text(text);
        record.set_body(AnyValue::from(body));
        record.add_attribute("table", "orders");
        logger.emit(record);
    };

    let root = tracer
        .span_builder("GET /orders")
        .with_kind(SpanKind::Server)
        .with_attributes([KeyValue::new("http.route", "/orders")])
        .start(&tracer);
    let cx = Context::current_with_span(root);
    {
        // Attached so the log records pick up the trace and span id.
        let _guard = cx.clone().attach();
        emit(Severity::Info, "INFO", "handling /orders");
        let mut child = tracer
            .span_builder("SELECT orders")
            .with_kind(SpanKind::Client)
            .start_with_context(&tracer, &cx);
        child.add_event("exception", vec![]);
        child.set_status(Status::error("connection reset"));
        child.end();
        emit(Severity::Error, "ERROR", "db failed for orders");
        requests.add(3, &[KeyValue::new("route", "/orders")]);
        for v in [5.0, 12.0, 40.0, 250.0] {
            latency.record(v, &[]);
            payload.record(v * 100.0, &[]);
        }
    }
    cx.span().end();

    tracers.shutdown()?;
    meters.shutdown()?;
    loggers.shutdown()?;
    Ok(())
}
