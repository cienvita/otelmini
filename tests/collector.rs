//! End to end tests: start the collector on free ports, send it OTLP the
//! way an SDK would, and assert through the JSON API.

use opentelemetry_proto::tonic::collector::logs::v1::logs_service_client::LogsServiceClient;
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_client::MetricsServiceClient;
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1 as pm;
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
use otelmini::{Config, Limits, Running};
use prost::Message;
use serde_json::{Value, json};
use std::io::Write;
use std::time::{Duration, Instant};
use tonic::codec::CompressionEncoding;

const PROTOBUF: &str = "application/x-protobuf";

async fn start_with(limits: Limits) -> Running {
    otelmini::start(Config {
        grpc_port: 0,
        http_port: 0,
        api_port: 0,
        limits,
        ..Config::default()
    })
    .await
    .expect("collector starts")
}

async fn start() -> Running {
    start_with(Config::default().limits).await
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("client builds")
}

async fn api(r: &Running, path: &str) -> Value {
    let resp = client()
        .get(format!("http://{}{path}", r.api))
        .send()
        .await
        .expect("api answers");
    assert!(resp.status().is_success(), "{path}: {}", resp.status());
    serde_json::from_slice(&resp.bytes().await.expect("api body")).expect("api returns JSON")
}

async fn set_fault(r: &Running, fault: Value) {
    let resp = client()
        .put(format!("http://{}/api/fault", r.api))
        .body(fault.to_string())
        .send()
        .await
        .expect("api answers");
    assert!(resp.status().is_success(), "set fault: {}", resp.status());
}

async fn clear_fault(r: &Running) {
    client()
        .delete(format!("http://{}/api/fault", r.api))
        .send()
        .await
        .expect("api answers");
}

async fn post(r: &Running, path: &str, body: Vec<u8>) -> reqwest::Response {
    client()
        .post(format!("http://{}{path}", r.http))
        .header("content-type", PROTOBUF)
        .body(body)
        .send()
        .await
        .expect("collector answers")
}

fn kv(key: &str, value: &str) -> KeyValue {
    KeyValue {
        key: key.to_owned(),
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(value.to_owned())),
        }),
        ..Default::default()
    }
}

fn resource(service: &str) -> Option<Resource> {
    Some(Resource {
        attributes: vec![kv("service.name", service), kv("deployment", "dev")],
        ..Default::default()
    })
}

fn log(severity: i32, body: &str, attributes: Vec<KeyValue>) -> LogRecord {
    LogRecord {
        time_unix_nano: otelmini::model::now_ns(),
        severity_number: severity,
        body: Some(AnyValue {
            value: Some(any_value::Value::StringValue(body.to_owned())),
        }),
        attributes,
        ..Default::default()
    }
}

fn logs(service: &str, records: Vec<LogRecord>) -> ExportLogsServiceRequest {
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: resource(service),
            scope_logs: vec![ScopeLogs {
                log_records: records,
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

fn sample_logs() -> ExportLogsServiceRequest {
    logs(
        "api",
        vec![
            log(9, "server started", vec![]),
            log(13, "slow query", vec![kv("db", "orders")]),
            log(17, "db Timeout after 5s", vec![kv("db", "orders")]),
        ],
    )
}

fn gzip(data: &[u8]) -> Vec<u8> {
    let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    e.write_all(data).expect("gzip write");
    e.finish().expect("gzip finish")
}

#[tokio::test]
async fn http_protobuf_logs_can_be_filtered() {
    let r = start().await;
    let resp = post(&r, "/v1/logs", sample_logs().encode_to_vec()).await;
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.headers()["content-type"], PROTOBUF);
    let decoded = ExportLogsServiceResponse::decode(resp.bytes().await.unwrap()).unwrap();
    assert!(decoded.partial_success.is_none());

    assert_eq!(api(&r, "/api/logs").await["total"], 3);
    let errors = api(&r, "/api/logs?service=api&severity=error").await;
    assert_eq!(errors["total"], 1);
    assert_eq!(errors["items"][0]["body"], "db Timeout after 5s");
    assert_eq!(errors["items"][0]["severity_text"], "ERROR");
    assert_eq!(errors["items"][0]["resource"]["deployment"], "dev");
    assert_eq!(api(&r, "/api/logs?severity=warn").await["total"], 2);
    assert_eq!(api(&r, "/api/logs?q=timeout").await["total"], 1);
    assert_eq!(api(&r, "/api/logs?attr=db%3Dorders").await["total"], 2);
    assert_eq!(api(&r, "/api/logs?attr=db").await["total"], 2);
    assert_eq!(api(&r, "/api/logs?attr=!db").await["total"], 1);
    assert_eq!(api(&r, "/api/logs?attr=db!%3Dorders").await["total"], 1);
    assert_eq!(api(&r, "/api/logs?attr=db%5E%3Dord").await["total"], 2);
    assert_eq!(api(&r, "/api/logs?attr=db~%3D%5Eo.*s%24").await["total"], 2);
    assert_eq!(
        api(&r, "/api/logs?resource=deployment%5E%3Dde").await["total"],
        3
    );
    assert_eq!(
        api(&r, "/api/logs?regex=after%20%5Cd%2Bs%24").await["total"],
        1
    );
    assert_eq!(
        api(&r, "/api/logs?resource=deployment%3Dprod").await["total"],
        0
    );
    assert_eq!(api(&r, "/api/logs?service=other").await["total"], 0);
    assert_eq!(api(&r, "/api/logs?since=1m").await["total"], 3);
    assert_eq!(
        api(&r, "/api/logs?until=2000-01-01T00:00:00Z").await["total"],
        0
    );
    assert_eq!(api(&r, "/api/logs?limit=1").await["returned"], 1);

    // The cursor from one call selects only what arrived after it.
    let cursor = api(&r, "/api/logs").await["last_seq"].as_u64().unwrap();
    assert_eq!(api(&r, "/api/stats").await["last_seq"], cursor);
    let after = format!("/api/logs?after_seq={cursor}");
    assert_eq!(api(&r, &after).await["total"], 0);
    post(&r, "/v1/logs", sample_logs().encode_to_vec()).await;
    assert_eq!(api(&r, &after).await["total"], 3);
    let waited = api(
        &r,
        &format!("/api/wait?signal=logs&after_seq={cursor}&count=3&timeout=1s"),
    )
    .await;
    assert_eq!(waited["matched"], true);
    // The wait hands back what it waited for.
    assert_eq!(waited["returned"], 3);
    assert_eq!(waited["items"][2]["body"], "db Timeout after 5s");
    assert_eq!(waited["last_seq"], cursor + 3);

    let bad = client()
        .get(format!("http://{}/api/logs?servce=api", r.api))
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status(), 400);
    let text = client()
        .get(format!(
            "http://{}/api/logs?format=text&attr=db&limit=1",
            r.api
        ))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        text.ends_with("ERROR api db Timeout after 5s db=orders\n"),
        "{text}"
    );
    assert_eq!(text.lines().count(), 1);

    let bad_regex = client()
        .get(format!("http://{}/api/logs?regex=(", r.api))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_regex.status(), 400);
}

#[tokio::test]
async fn http_gzip_request_is_accepted() {
    let r = start().await;
    let resp = client()
        .post(format!("http://{}/v1/logs", r.http))
        .header("content-type", PROTOBUF)
        .header("content-encoding", "gzip")
        .body(gzip(&sample_logs().encode_to_vec()))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(api(&r, "/api/logs").await["total"], 3);
    let stats = api(&r, "/api/stats").await;
    assert_eq!(stats["signals"]["logs"]["total"]["compressed_requests"], 1);
}

#[tokio::test]
async fn http_json_traces_can_be_looked_up() {
    let r = start().await;
    let trace_id = "0102030405060708090a0b0c0d0e0f10";
    let body = json!({
        "resourceSpans": [{
            "resource": { "attributes": [
                { "key": "service.name", "value": { "stringValue": "web" } }
            ]},
            "scopeSpans": [{
                "scope": { "name": "http", "version": "1.2" },
                "spans": [
                    {
                        "traceId": trace_id,
                        "spanId": "0102030405060708",
                        "name": "GET /orders",
                        "kind": 2,
                        "startTimeUnixNano": "1700000000000000000",
                        "endTimeUnixNano": "1700000000250000000",
                        "attributes": [
                            { "key": "http.status", "value": { "intValue": "500" } }
                        ]
                    },
                    {
                        "traceId": trace_id,
                        "spanId": "1112131415161718",
                        "parentSpanId": "0102030405060708",
                        "name": "SELECT orders",
                        "kind": 3,
                        "startTimeUnixNano": "1700000000050000000",
                        "endTimeUnixNano": "1700000000200000000",
                        "status": { "code": 2, "message": "connection reset" },
                        "events": [
                            { "timeUnixNano": "1700000000190000000", "name": "exception" }
                        ]
                    }
                ]
            }]
        }]
    });
    let resp = client()
        .post(format!("http://{}/v1/traces", r.http))
        .header("content-type", "application/json")
        .body(body.to_string())
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.headers()["content-type"], "application/json");

    let trace = api(&r, &format!("/api/traces/{trace_id}")).await;
    assert_eq!(trace["span_count"], 2);
    assert_eq!(trace["root_name"], "GET /orders");
    assert_eq!(trace["status"], "error");
    assert_eq!(trace["duration_ms"], 250.0);
    assert_eq!(trace["spans"][0]["kind"], "server");
    assert_eq!(trace["spans"][0]["attributes"]["http.status"], 500);
    assert_eq!(trace["spans"][1]["status_message"], "connection reset");
    assert_eq!(trace["spans"][1]["events"][0]["name"], "exception");
    assert_eq!(trace["spans"][1]["scope"]["name"], "http");

    let list = api(&r, "/api/traces?service=web").await;
    assert_eq!(list["total"], 1);
    assert_eq!(list["items"][0]["trace_id"], trace_id);
    assert_eq!(api(&r, "/api/traces?status=ok").await["total"], 0);
    assert_eq!(api(&r, "/api/traces?status=error").await["total"], 1);
    assert_eq!(api(&r, "/api/spans?kind=client").await["total"], 1);

    let missing = client()
        .get(format!("http://{}/api/traces/ffff", r.api))
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), 404);
}

fn number_point(value: i64, start: u64, attributes: Vec<KeyValue>) -> pm::NumberDataPoint {
    pm::NumberDataPoint {
        attributes,
        start_time_unix_nano: start,
        time_unix_nano: otelmini::model::now_ns(),
        value: Some(pm::number_data_point::Value::AsInt(value)),
        ..Default::default()
    }
}

fn metric(name: &str, data: pm::metric::Data) -> pm::Metric {
    pm::Metric {
        name: name.to_owned(),
        unit: "1".to_owned(),
        data: Some(data),
        ..Default::default()
    }
}

fn metrics(service: &str, metrics: Vec<pm::Metric>) -> ExportMetricsServiceRequest {
    ExportMetricsServiceRequest {
        resource_metrics: vec![pm::ResourceMetrics {
            resource: resource(service),
            scope_metrics: vec![pm::ScopeMetrics {
                metrics,
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

fn all_five_kinds(requests: i64, start: u64) -> Vec<pm::Metric> {
    use pm::metric::Data;
    let now = otelmini::model::now_ns();
    vec![
        metric(
            "requests",
            Data::Sum(pm::Sum {
                data_points: vec![
                    number_point(requests, start, vec![kv("route", "/a")]),
                    number_point(1, start, vec![kv("route", "/b")]),
                ],
                aggregation_temporality: 2,
                is_monotonic: true,
            }),
        ),
        metric(
            "queue_depth",
            Data::Gauge(pm::Gauge {
                data_points: vec![number_point(7, 0, vec![])],
            }),
        ),
        metric(
            "latency",
            Data::Histogram(pm::Histogram {
                data_points: vec![pm::HistogramDataPoint {
                    time_unix_nano: now,
                    count: 4,
                    sum: Some(60.0),
                    bucket_counts: vec![2, 0, 2],
                    explicit_bounds: vec![10.0, 20.0],
                    min: Some(1.0),
                    max: Some(50.0),
                    ..Default::default()
                }],
                aggregation_temporality: 1,
            }),
        ),
        metric(
            "payload_size",
            Data::ExponentialHistogram(pm::ExponentialHistogram {
                data_points: vec![pm::ExponentialHistogramDataPoint {
                    time_unix_nano: now,
                    count: 4,
                    scale: 0,
                    positive: Some(pm::exponential_histogram_data_point::Buckets {
                        offset: 0,
                        bucket_counts: vec![1, 1, 2],
                    }),
                    ..Default::default()
                }],
                aggregation_temporality: 1,
            }),
        ),
        metric(
            "gc_pause",
            Data::Summary(pm::Summary {
                data_points: vec![pm::SummaryDataPoint {
                    time_unix_nano: now,
                    count: 3,
                    sum: 0.5,
                    quantile_values: vec![pm::summary_data_point::ValueAtQuantile {
                        quantile: 0.99,
                        value: 0.3,
                    }],
                    ..Default::default()
                }],
            }),
        ),
    ]
}

#[tokio::test]
async fn grpc_metrics_of_every_kind_are_stored() {
    let r = start().await;
    let mut grpc = MetricsServiceClient::connect(format!("http://{}", r.grpc))
        .await
        .unwrap()
        .send_compressed(CompressionEncoding::Gzip)
        .accept_compressed(CompressionEncoding::Gzip);
    grpc.export(metrics("api", all_five_kinds(10, 1_000)))
        .await
        .unwrap();
    // A later start time on a cumulative series is a restart.
    grpc.export(metrics("api", all_five_kinds(2, 2_000)))
        .await
        .unwrap();

    let list = api(&r, "/api/metrics?service=api").await;
    let kinds: Vec<(String, String)> = list["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| {
            (
                m["name"].as_str().unwrap().to_owned(),
                m["kind"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    let expect = |name: &str, kind: &str| {
        assert!(
            kinds.contains(&(name.to_owned(), kind.to_owned())),
            "{name} should be listed as {kind}: {kinds:?}"
        );
    };
    expect("requests", "sum");
    expect("queue_depth", "gauge");
    expect("latency", "histogram");
    expect("payload_size", "exponential_histogram");
    expect("gc_pause", "summary");

    let requests = api(&r, "/api/series?name=requests&attr=route%3D/a").await;
    assert_eq!(requests["total"], 1);
    let s = &requests["items"][0];
    assert_eq!(s["temporality"], "cumulative");
    assert_eq!(s["monotonic"], true);
    assert_eq!(s["attributes"]["route"], "/a");
    assert_eq!(s["point_count"], 2);
    assert_eq!(s["resets"], 1);
    assert_eq!(s["latest"]["value"], 2);
    assert_eq!(s["points"][0]["value"], 10);
    assert_eq!(api(&r, "/api/series?name=requests").await["total"], 2);

    let latency = api(&r, "/api/series?name=latency&quantile=0.25,1&points=0").await;
    let latest = &latency["items"][0]["latest"];
    assert_eq!(latest["count"], 4);
    assert_eq!(latest["sum"], 60.0);
    assert_eq!(latest["quantiles"]["0.25"], 5.5);
    assert_eq!(latest["quantiles"]["1"], 50.0);
    assert_eq!(latency["items"][0]["points"].as_array().unwrap().len(), 0);

    let size = api(&r, "/api/series?name=payload_size&quantile=0.5").await;
    assert_eq!(size["items"][0]["latest"]["quantiles"]["0.5"], 4.0);

    let gc = api(&r, "/api/series?name=gc_pause").await;
    assert_eq!(gc["items"][0]["latest"]["quantile_values"][0]["value"], 0.3);

    let stats = api(&r, "/api/stats").await;
    let total = &stats["signals"]["metrics"]["total"];
    assert_eq!(total["requests"], 2);
    assert_eq!(total["records_accepted"], 12);
    assert_eq!(stats["stored"]["metric_points"], 12);
}

#[tokio::test]
async fn grpc_logs_are_stored() {
    let r = start().await;
    let mut grpc = LogsServiceClient::connect(format!("http://{}", r.grpc))
        .await
        .unwrap();
    grpc.export(sample_logs()).await.unwrap();
    assert_eq!(api(&r, "/api/logs?service=api").await["total"], 3);

    let services = api(&r, "/api/services?within=1m").await;
    assert_eq!(services[0]["service"], "api");
    assert_eq!(services[0]["active"], true);
    assert_eq!(services[0]["logs"], 3);
}

#[tokio::test]
async fn bad_requests_are_refused_and_counted() {
    let r = start_with(Limits {
        max_body_bytes: 1024,
        max_decompressed_bytes: 4096,
    })
    .await;

    let garbage = post(&r, "/v1/logs", vec![0xff; 16]).await;
    assert_eq!(garbage.status(), 400);

    let wrong_type = client()
        .post(format!("http://{}/v1/logs", r.http))
        .header("content-type", "text/plain")
        .body("hello")
        .send()
        .await
        .unwrap();
    assert_eq!(wrong_type.status(), 415);

    let too_big = post(&r, "/v1/logs", vec![0; 2048]).await;
    assert_eq!(too_big.status(), 413);
    let status = otelmini::status::RpcStatus::decode(too_big.bytes().await.unwrap()).unwrap();
    assert_eq!(status.code, 8, "RESOURCE_EXHAUSTED");

    // Small on the wire, large once decompressed.
    let bomb = client()
        .post(format!("http://{}/v1/logs", r.http))
        .header("content-type", PROTOBUF)
        .header("content-encoding", "gzip")
        .body(gzip(&vec![0; 100_000]))
        .send()
        .await
        .unwrap();
    assert_eq!(bomb.status(), 413);

    let stats = api(&r, "/api/stats").await;
    let total = &stats["signals"]["logs"]["total"];
    assert_eq!(total["requests"], 4);
    assert_eq!(total["rejected_requests"], 4);
    assert_eq!(total["decode_errors"], 1);
    assert_eq!(total["records_accepted"], 0);
    assert_eq!(
        stats["signals"]["logs"]["senders"]["127.0.0.1"]["requests"],
        4
    );
}

#[tokio::test]
async fn grpc_request_over_the_size_limit_is_refused_and_counted() {
    let r = start_with(Limits {
        max_body_bytes: 1024,
        max_decompressed_bytes: 64,
    })
    .await;
    let mut grpc = LogsServiceClient::connect(format!("http://{}", r.grpc))
        .await
        .unwrap();
    let err = grpc.export(sample_logs()).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::OutOfRange);

    let stats = api(&r, "/api/stats").await;
    let total = &stats["signals"]["logs"]["total"];
    assert_eq!(total["rejected_requests"], 1);
    assert_eq!(total["decode_errors"], 0);
    assert_eq!(stats["stored"]["logs"], 0);
}

#[tokio::test]
async fn grpc_body_limit_applies_to_the_message_as_sent() {
    let r = start_with(Limits {
        max_body_bytes: 1024,
        max_decompressed_bytes: 1 << 20,
    })
    .await;
    let big = logs("api", vec![log(9, &"x".repeat(4096), vec![])]);
    let mut grpc = LogsServiceClient::connect(format!("http://{}", r.grpc))
        .await
        .unwrap();
    let err = grpc.export(big.clone()).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::ResourceExhausted);
    grpc.export(sample_logs()).await.unwrap();

    // The same message is small once gzipped, and is accepted.
    let mut gz = grpc.send_compressed(CompressionEncoding::Gzip);
    gz.export(big).await.unwrap();

    // One that is still over the limit after gzip is not. Hex of a
    // counter does not compress below the limit.
    let noise: String = (0..4000u32)
        .map(|i| format!("{:08x}", i.wrapping_mul(2654435761)))
        .collect();
    let err = gz
        .export(logs("api", vec![log(9, &noise, vec![])]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::ResourceExhausted);

    let stats = api(&r, "/api/stats").await;
    assert_eq!(stats["signals"]["logs"]["total"]["rejected_requests"], 2);
    assert_eq!(stats["stored"]["logs"], 4);
}

#[tokio::test]
async fn span_with_bad_id_is_a_partial_success() {
    let r = start().await;
    let span = |trace_id: Vec<u8>| Span {
        trace_id,
        span_id: vec![1; 8],
        name: "work".to_owned(),
        ..Default::default()
    };
    let req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: resource("api"),
            scope_spans: vec![ScopeSpans {
                spans: vec![span(vec![7; 16]), span(vec![7; 3])],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let resp = post(&r, "/v1/traces", req.encode_to_vec()).await;
    assert_eq!(resp.status(), 200);
    let decoded = ExportTraceServiceResponse::decode(resp.bytes().await.unwrap()).unwrap();
    let partial = decoded.partial_success.expect("partial success is set");
    assert_eq!(partial.rejected_spans, 1);
    assert!(partial.error_message.contains("trace_id"));

    assert_eq!(api(&r, "/api/spans").await["total"], 1);
    let stats = api(&r, "/api/stats").await;
    assert_eq!(stats["signals"]["traces"]["total"]["records_rejected"], 1);
}

#[tokio::test]
async fn status_fault_applies_for_the_given_number_of_requests() {
    let r = start().await;
    set_fault(
        &r,
        json!({ "mode": "status", "status": 503, "retry_after_s": 2, "times": 1 }),
    )
    .await;

    let first = post(&r, "/v1/logs", sample_logs().encode_to_vec()).await;
    assert_eq!(first.status(), 503);
    assert_eq!(first.headers()["retry-after"], "2");
    assert_eq!(api(&r, "/api/logs").await["total"], 0);

    let second = post(&r, "/v1/logs", sample_logs().encode_to_vec()).await;
    assert_eq!(second.status(), 200);
    assert_eq!(api(&r, "/api/logs").await["total"], 3);
    assert_eq!(api(&r, "/api/fault").await["remaining"], 0);
}

#[tokio::test]
async fn status_fault_reaches_grpc_senders_as_a_grpc_status() {
    let r = start().await;
    let mut grpc = LogsServiceClient::connect(format!("http://{}", r.grpc))
        .await
        .unwrap();
    set_fault(
        &r,
        json!({ "mode": "status", "status": 429, "retry_after_s": 1 }),
    )
    .await;
    // Setting a fault drops open connections, so the first call after it
    // may fail on the old connection instead of reaching the fault.
    let mut code = None;
    for _ in 0..5 {
        let err = grpc.export(sample_logs()).await.unwrap_err();
        code = Some(err.code());
        if err.code() == tonic::Code::ResourceExhausted {
            let status = otelmini::status::RpcStatus::decode(err.details()).unwrap();
            let detail = &status.details[0];
            assert_eq!(detail.type_url, "type.googleapis.com/google.rpc.RetryInfo");
            let info = otelmini::status::RetryInfo::decode(detail.value.as_slice()).unwrap();
            assert_eq!(info.retry_delay.unwrap().seconds, 1);
            break;
        }
    }
    assert_eq!(code, Some(tonic::Code::ResourceExhausted));
    assert_eq!(api(&r, "/api/logs").await["total"], 0);
}

#[tokio::test]
async fn redirect_fault_sends_a_location() {
    let r = start().await;
    set_fault(
        &r,
        json!({ "mode": "redirect", "location": "http://127.0.0.1:1/v1/logs" }),
    )
    .await;
    let resp = post(&r, "/v1/logs", sample_logs().encode_to_vec()).await;
    assert_eq!(resp.status(), 307);
    assert_eq!(resp.headers()["location"], "http://127.0.0.1:1/v1/logs");
}

#[tokio::test]
async fn close_fault_breaks_the_response() {
    let r = start().await;
    set_fault(&r, json!({ "mode": "close" })).await;
    let sent = client()
        .post(format!("http://{}/v1/logs", r.http))
        .header("content-type", PROTOBUF)
        .body(sample_logs().encode_to_vec())
        .send()
        .await;
    let failed = match sent {
        Err(_) => true,
        Ok(resp) => resp.bytes().await.is_err(),
    };
    assert!(failed, "the response should end before its declared length");
}

#[tokio::test]
async fn slow_fault_delays_the_response_but_stores_the_data() {
    let r = start().await;
    set_fault(&r, json!({ "mode": "slow", "delay_ms": 300 })).await;
    let started = Instant::now();
    let resp = post(&r, "/v1/logs", sample_logs().encode_to_vec()).await;
    assert_eq!(resp.status(), 200);
    assert!(started.elapsed() >= Duration::from_millis(300));
    assert_eq!(api(&r, "/api/logs").await["total"], 3);
}

#[tokio::test]
async fn hang_fault_never_answers() {
    let r = start().await;
    set_fault(&r, json!({ "mode": "hang" })).await;
    let sent = client()
        .post(format!("http://{}/v1/logs", r.http))
        .header("content-type", PROTOBUF)
        .timeout(Duration::from_millis(300))
        .body(sample_logs().encode_to_vec())
        .send()
        .await;
    assert!(sent.unwrap_err().is_timeout());

    clear_fault(&r).await;
    let resp = post(&r, "/v1/logs", sample_logs().encode_to_vec()).await;
    assert_eq!(resp.status(), 200);
}

#[tokio::test]
async fn refuse_fault_closes_the_listener_until_cleared() {
    let r = start().await;
    set_fault(&r, json!({ "mode": "refuse" })).await;
    let url = format!("http://{}/v1/logs", r.http);
    let try_post = || async {
        client()
            .post(&url)
            .header("content-type", PROTOBUF)
            .timeout(Duration::from_secs(2))
            .body(sample_logs().encode_to_vec())
            .send()
            .await
    };

    // Closing the listener is asynchronous, so allow it a moment.
    let mut refused = false;
    for _ in 0..50 {
        if try_post().await.is_err() {
            refused = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(refused, "connects should fail while refusing");
    // The admin listener is not affected, and says the ports are closed.
    assert_eq!(api(&r, "/api/fault").await["mode"], "refuse");
    let ready = || async {
        client()
            .get(format!("http://{}/readyz", r.api))
            .send()
            .await
            .unwrap()
    };
    let not_ready = ready().await;
    assert_eq!(not_ready.status(), 503);
    let body: Value = serde_json::from_slice(&not_ready.bytes().await.unwrap()).unwrap();
    assert_eq!(body["http"], false);

    clear_fault(&r).await;
    // Readiness is what a caller waits on for the port to be back.
    let mut back = false;
    for _ in 0..100 {
        if ready().await.status() == 200 {
            back = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(back, "readyz should turn ok again");
    let resp = try_post()
        .await
        .expect("the listener is back on the same port");
    assert_eq!(resp.status(), 200);
}

#[tokio::test]
async fn invalid_fault_is_refused() {
    let r = start().await;
    for bad in [
        json!({ "mode": "explode" }),
        json!({ "mode": "status", "status": 200 }),
        json!({ "mode": "slow" }),
        json!({ "mode": "refuse", "times": 2 }),
    ] {
        let resp = client()
            .put(format!("http://{}/api/fault", r.api))
            .body(bad.to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400, "{bad}");
    }
    assert_eq!(api(&r, "/api/fault").await["mode"], "none");
}

#[tokio::test]
async fn wait_returns_when_records_arrive_and_reset_clears_them() {
    let r = start().await;
    let http = r.http;
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        client()
            .post(format!("http://{http}/v1/logs"))
            .header("content-type", PROTOBUF)
            .body(sample_logs().encode_to_vec())
            .send()
            .await
            .expect("collector answers");
    });

    let waited = api(
        &r,
        "/api/wait?signal=logs&service=api&severity=error&count=1&timeout=5s",
    )
    .await;
    assert_eq!(waited["matched"], true);
    assert_eq!(waited["count"], 1);

    let timed_out = client()
        .get(format!(
            "http://{}/api/wait?signal=logs&count=10&timeout=100ms",
            r.api
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(timed_out.status(), 408);
    let body: Value = serde_json::from_slice(&timed_out.bytes().await.unwrap()).unwrap();
    assert_eq!(body["matched"], false);
    assert_eq!(body["count"], 3);

    let no_signal = client()
        .get(format!("http://{}/api/wait?count=1", r.api))
        .send()
        .await
        .unwrap();
    assert_eq!(no_signal.status(), 400);

    let reset = client()
        .post(format!("http://{}/api/reset", r.api))
        .send()
        .await
        .unwrap();
    assert_eq!(reset.status(), 200);
    assert_eq!(api(&r, "/api/logs").await["total"], 0);
    assert_eq!(api(&r, "/api/services").await, json!([]));
    let stats = api(&r, "/api/stats").await;
    assert_eq!(stats["signals"]["logs"]["total"]["requests"], 0);
}

fn read_lines(dir: &std::path::Path, name: &str) -> Vec<Value> {
    std::fs::read_to_string(dir.join(name))
        .unwrap_or_default()
        .lines()
        .map(|l| serde_json::from_str(l).expect("each line is JSON"))
        .collect()
}

#[tokio::test]
async fn jsonl_files_mirror_what_arrives() {
    let dir = std::env::temp_dir().join(format!("otelmini-it-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let r = otelmini::start(Config {
        grpc_port: 0,
        http_port: 0,
        api_port: 0,
        jsonl_dir: Some(dir.clone()),
        ..Config::default()
    })
    .await
    .unwrap();

    post(&r, "/v1/logs", sample_logs().encode_to_vec()).await;
    post(&r, "/v1/logs", vec![0xff; 16]).await;
    let mut grpc = MetricsServiceClient::connect(format!("http://{}", r.grpc))
        .await
        .unwrap()
        .send_compressed(CompressionEncoding::Gzip);
    grpc.export(metrics("api", all_five_kinds(10, 1_000)))
        .await
        .unwrap();
    let span = Span {
        trace_id: vec![7; 16],
        span_id: vec![1; 8],
        name: "work".to_owned(),
        ..Default::default()
    };
    let bad_span = Span {
        trace_id: vec![7; 3],
        ..span.clone()
    };
    let traces = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: resource("api"),
            scope_spans: vec![ScopeSpans {
                spans: vec![span, bad_span],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    post(&r, "/v1/traces", traces.encode_to_vec()).await;

    let logs = read_lines(&dir, "logs.jsonl");
    assert_eq!(logs.len(), 3);
    assert_eq!(logs[2]["body"], "db Timeout after 5s");
    assert_eq!(logs[2]["service"], "api");
    assert_eq!(logs[2]["seq"], 3);

    let points = read_lines(&dir, "metrics.jsonl");
    assert_eq!(points.len(), 6);
    assert_eq!(points[0]["name"], "requests");
    assert_eq!(points[0]["attributes"]["route"], "/a");
    assert_eq!(points[0]["value"], 10);
    let latency = points.iter().find(|p| p["name"] == "latency").unwrap();
    assert_eq!(latency["kind"], "histogram");
    assert_eq!(latency["quantiles"]["0.5"], 10.0);

    let spans = read_lines(&dir, "spans.jsonl");
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0]["name"], "work");

    let rejected = read_lines(&dir, "rejected.jsonl");
    assert_eq!(rejected.len(), 2);
    assert_eq!(rejected[0]["status"], 400);
    assert_eq!(rejected[0]["signal"], "logs");
    assert!(rejected[0]["time"].is_string());
    assert_eq!(rejected[1]["partial"], true);
    assert_eq!(rejected[1]["records_rejected"], 1);

    let stats = api(&r, "/api/stats").await;
    assert_eq!(
        stats["signals"]["metrics"]["total"]["compressed_requests"],
        1
    );
    assert_eq!(stats["signals"]["logs"]["total"]["compressed_requests"], 0);
    assert!(stats["jsonl_dir"].is_string());

    client()
        .post(format!("http://{}/api/reset", r.api))
        .send()
        .await
        .unwrap();
    for name in [
        "logs.jsonl",
        "metrics.jsonl",
        "spans.jsonl",
        "rejected.jsonl",
    ] {
        assert!(read_lines(&dir, name).is_empty(), "{name} is emptied");
    }
    post(&r, "/v1/logs", sample_logs().encode_to_vec()).await;
    assert_eq!(read_lines(&dir, "logs.jsonl").len(), 3);

    drop(r);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn health_endpoints_answer() {
    let r = start().await;
    assert_eq!(api(&r, "/healthz").await["status"], "ok");
    assert_eq!(api(&r, "/readyz").await["status"], "ok");
}

#[tokio::test]
async fn oldest_records_are_dropped_at_the_limit() {
    let r = otelmini::start(Config {
        grpc_port: 0,
        http_port: 0,
        api_port: 0,
        max_records: 2,
        ..Config::default()
    })
    .await
    .unwrap();
    post(&r, "/v1/logs", sample_logs().encode_to_vec()).await;
    let stored = api(&r, "/api/logs").await;
    assert_eq!(stored["total"], 2);
    assert_eq!(stored["items"][0]["body"], "slow query");
}

#[tokio::test]
async fn status_fault_answers_a_json_sender_in_json() {
    let r = start().await;
    set_fault(
        &r,
        json!({ "mode": "status", "status": 429, "retry_after_s": 3 }),
    )
    .await;
    let resp = client()
        .post(format!("http://{}/v1/logs", r.http))
        .header("content-type", "application/json; charset=utf-8")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 429);
    assert_eq!(resp.headers()["content-type"], "application/json");
    assert_eq!(resp.headers()["retry-after"], "3");
    let body: Value = serde_json::from_slice(&resp.bytes().await.unwrap()).unwrap();
    assert_eq!(body["code"], 8);
    assert_eq!(body["details"][0]["retryDelay"], "3s");

    let proto = post(&r, "/v1/logs", sample_logs().encode_to_vec()).await;
    assert_eq!(proto.headers()["content-type"], PROTOBUF);
    let status = otelmini::status::RpcStatus::decode(proto.bytes().await.unwrap()).unwrap();
    assert_eq!(status.code, 8);
}

#[tokio::test]
async fn after_seq_pages_forward_without_skipping() {
    let r = start().await;
    let records = (0..7)
        .map(|i| log(9, &format!("line {i}"), vec![]))
        .collect();
    post(&r, "/v1/logs", logs("api", records).encode_to_vec()).await;

    // Without a cursor, limit means the most recent.
    let recent = api(&r, "/api/logs?limit=3").await;
    assert_eq!(recent["items"][0]["body"], "line 4");

    let mut cursor = 0;
    let mut seen = Vec::new();
    loop {
        let page = api(&r, &format!("/api/logs?after_seq={cursor}&limit=3")).await;
        let items = page["items"].as_array().unwrap();
        if items.is_empty() {
            // An empty page hands the cursor back.
            assert_eq!(page["last_seq"], cursor);
            break;
        }
        seen.extend(items.iter().map(|i| i["body"].as_str().unwrap().to_owned()));
        cursor = page["last_seq"].as_u64().unwrap();
    }
    let want: Vec<String> = (0..7).map(|i| format!("line {i}")).collect();
    assert_eq!(seen, want);
}

#[tokio::test]
async fn instances_and_scopes_are_separate_series() {
    use pm::metric::Data;
    let r = start().await;
    let export = |instance: &str, scope: &str, value: i64, start: u64| {
        let sum = Data::Sum(pm::Sum {
            data_points: vec![number_point(value, start, vec![])],
            aggregation_temporality: 2,
            is_monotonic: true,
        });
        ExportMetricsServiceRequest {
            resource_metrics: vec![pm::ResourceMetrics {
                resource: Some(Resource {
                    attributes: vec![
                        kv("service.name", "api"),
                        kv("service.instance.id", instance),
                    ],
                    ..Default::default()
                }),
                scope_metrics: vec![pm::ScopeMetrics {
                    scope: Some(
                        opentelemetry_proto::tonic::common::v1::InstrumentationScope {
                            name: scope.to_owned(),
                            ..Default::default()
                        },
                    ),
                    metrics: vec![metric("requests", sum)],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
    };
    // Two instances with different start times, interleaved. Read as one
    // series this would look like a restart on every export.
    for value in 1..=3 {
        for (instance, start) in [("a", 1_000), ("b", 2_000)] {
            let req = export(instance, "http", value, start);
            post(&r, "/v1/metrics", req.encode_to_vec()).await;
        }
    }
    post(
        &r,
        "/v1/metrics",
        export("a", "db", 9, 1_000).encode_to_vec(),
    )
    .await;

    let series = api(&r, "/api/series?name=requests").await;
    assert_eq!(series["total"], 3);
    for s in series["items"].as_array().unwrap() {
        assert_eq!(s["resets"], 0, "{s}");
    }
    let a = api(
        &r,
        "/api/series?name=requests&resource=service.instance.id%3Da",
    )
    .await;
    assert_eq!(a["total"], 2);
    assert_eq!(api(&r, "/api/metrics").await["items"][0]["series"], 3);
}

#[tokio::test]
async fn logs_and_metrics_with_bad_fields_are_a_partial_success() {
    use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceResponse;
    let r = start().await;
    let mut bad = log(9, "bad id", vec![]);
    bad.trace_id = vec![1; 3];
    let req = logs("api", vec![log(9, "fine", vec![]), bad]);
    let resp = post(&r, "/v1/logs", req.encode_to_vec()).await;
    let decoded = ExportLogsServiceResponse::decode(resp.bytes().await.unwrap()).unwrap();
    assert_eq!(decoded.partial_success.unwrap().rejected_log_records, 1);
    assert_eq!(api(&r, "/api/logs").await["total"], 1);

    let gauge = || {
        pm::metric::Data::Gauge(pm::Gauge {
            data_points: vec![number_point(1, 0, vec![])],
        })
    };
    let req = metrics("api", vec![metric("up", gauge()), metric("", gauge())]);
    let resp = post(&r, "/v1/metrics", req.encode_to_vec()).await;
    let decoded = ExportMetricsServiceResponse::decode(resp.bytes().await.unwrap()).unwrap();
    assert_eq!(decoded.partial_success.unwrap().rejected_data_points, 1);
    assert_eq!(api(&r, "/api/metrics").await["total"], 1);
}

#[tokio::test]
async fn records_older_than_max_age_are_dropped() {
    let r = otelmini::start(Config {
        grpc_port: 0,
        http_port: 0,
        api_port: 0,
        max_age: Some(Duration::from_millis(300)),
        ..Config::default()
    })
    .await
    .unwrap();
    post(&r, "/v1/logs", sample_logs().encode_to_vec()).await;
    assert_eq!(api(&r, "/api/logs").await["total"], 3);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(api(&r, "/api/logs").await["total"], 0);
    // Counters are not affected by eviction.
    let stats = api(&r, "/api/stats").await;
    assert_eq!(stats["signals"]["logs"]["total"]["records_accepted"], 3);
}

#[tokio::test]
async fn overview_counts_per_service_and_lists_recent_errors() {
    let r = start().await;
    post(&r, "/v1/logs", sample_logs().encode_to_vec()).await;
    post(
        &r,
        "/v1/logs",
        logs("worker", vec![log(9, "idle", vec![])]).encode_to_vec(),
    )
    .await;
    let span = |id: u8, code: i32| Span {
        trace_id: vec![id; 16],
        span_id: vec![id; 8],
        name: "work".to_owned(),
        status: Some(opentelemetry_proto::tonic::trace::v1::Status {
            code,
            ..Default::default()
        }),
        ..Default::default()
    };
    let req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: resource("api"),
            scope_spans: vec![ScopeSpans {
                spans: vec![span(1, 0), span(2, 2)],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    post(&r, "/v1/traces", req.encode_to_vec()).await;
    post(
        &r,
        "/v1/metrics",
        metrics("api", all_five_kinds(1, 1_000)).encode_to_vec(),
    )
    .await;

    let o = api(&r, "/api/overview").await;
    let services = o["services"].as_array().unwrap();
    assert_eq!(services.len(), 2);
    let a = &services[0];
    assert_eq!(a["service"], "api");
    assert_eq!(a["logs"], json!({ "total": 3, "warnings": 1, "errors": 1 }));
    assert_eq!(a["spans"], json!({ "total": 2, "errors": 1 }));
    assert_eq!(a["traces"], json!({ "total": 2, "errors": 1 }));
    assert_eq!(a["metrics"]["names"], 5);
    assert_eq!(services[1]["logs"]["total"], 1);
    assert_eq!(o["recent_error_logs"][0]["body"], "db Timeout after 5s");
    assert_eq!(o["recent_error_traces"].as_array().unwrap().len(), 1);
    assert_eq!(o["rejected"]["logs"]["requests"], 0);
    assert_eq!(o["fault"]["mode"], "none");

    let w = api(&r, "/api/overview?service=worker").await;
    assert_eq!(w["services"].as_array().unwrap().len(), 1);
    assert!(w["recent_error_logs"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn trace_is_returned_as_a_tree_with_self_time() {
    let r = start().await;
    let ms = 1_000_000u64;
    let span = |id: u8, parent: Option<u8>, start: u64, end: u64| Span {
        trace_id: vec![9; 16],
        span_id: vec![id; 8],
        parent_span_id: parent.map(|p| vec![p; 8]).unwrap_or_default(),
        name: format!("span {id}"),
        start_time_unix_nano: 1_000 * ms + start * ms,
        end_time_unix_nano: 1_000 * ms + end * ms,
        ..Default::default()
    };
    let req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: resource("api"),
            scope_spans: vec![ScopeSpans {
                spans: vec![
                    // Sent out of order on purpose.
                    span(3, Some(2), 20, 30),
                    span(4, Some(1), 60, 90),
                    span(1, None, 0, 100),
                    span(2, Some(1), 10, 50),
                    // Its parent never arrived.
                    span(5, Some(77), 40, 45),
                    // Two spans naming each other as parent.
                    span(6, Some(7), 200, 210),
                    span(7, Some(6), 201, 205),
                ],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    post(&r, "/v1/traces", req.encode_to_vec()).await;

    let id = "09".repeat(16);
    let t = api(&r, &format!("/api/traces/{id}")).await;
    let tree = t["tree"].as_array().unwrap();
    let names: Vec<&str> = tree.iter().map(|n| n["name"].as_str().unwrap()).collect();
    assert_eq!(names, ["span 1", "span 5", "span 6"]);

    let root = &tree[0];
    assert_eq!(root["duration_ms"], 100.0);
    // 100 ms less the children at 10..50 and 60..90.
    assert_eq!(root["self_ms"], 30.0);
    assert!(root.get("orphan").is_none());
    let kids = root["children"].as_array().unwrap();
    assert_eq!(kids[0]["name"], "span 2");
    assert_eq!(kids[0]["offset_ms"], 10.0);
    assert_eq!(kids[0]["self_ms"], 30.0);
    assert_eq!(kids[0]["children"][0]["name"], "span 3");
    assert_eq!(kids[1]["name"], "span 4");

    // Logs emitted inside the trace come back with it.
    let mut inside = log(17, "inside the trace", vec![]);
    inside.trace_id = vec![9; 16];
    inside.span_id = vec![2; 8];
    let req = logs("api", vec![inside, log(9, "unrelated", vec![])]);
    post(&r, "/v1/logs", req.encode_to_vec()).await;
    let t = api(&r, &format!("/api/traces/{id}")).await;
    let trace_logs = t["logs"].as_array().unwrap();
    assert_eq!(trace_logs.len(), 1);
    assert_eq!(trace_logs[0]["body"], "inside the trace");
    assert_eq!(trace_logs[0]["span_id"], "02".repeat(8));

    // Duration filters: on spans for spans, on the whole trace for traces.
    assert_eq!(api(&r, "/api/spans?min_duration=35ms").await["total"], 2);
    assert_eq!(
        api(&r, "/api/spans?min_duration=5ms&max_duration=10ms").await["total"],
        3
    );
    assert_eq!(api(&r, "/api/traces?min_duration=1s").await["total"], 0);
    assert_eq!(api(&r, "/api/traces?min_duration=200ms").await["total"], 1);

    let as_text = client()
        .get(format!("http://{}/api/traces/{id}?format=text", r.api))
        .send()
        .await
        .unwrap();
    assert!(
        as_text.headers()["content-type"]
            .to_str()
            .unwrap()
            .starts_with("text/plain")
    );
    let lines: Vec<String> = as_text
        .text()
        .await
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    assert!(lines[0].starts_with(&format!("trace {id} unset 210.0ms spans=7")));
    assert_eq!(lines[1], "       0.0ms span 1 [api] 100.0ms self=30.0ms");
    assert_eq!(lines[2], "      10.0ms   span 2 [api] 40.0ms self=30.0ms");
    assert_eq!(lines[3], "      20.0ms     span 3 [api] 10.0ms self=10.0ms");
    assert!(lines[5].ends_with("(parent not stored)"), "{}", lines[5]);
    assert_eq!(lines[8], "logs:");
    assert!(
        lines[9].ends_with("ERROR api inside the trace"),
        "{}",
        lines[9]
    );

    assert_eq!(tree[1]["orphan"], true);
    assert_eq!(tree[2]["children"][0]["name"], "span 7");
    assert_eq!(t["spans"].as_array().unwrap().len(), 7);
}

#[tokio::test]
async fn wait_for_metrics_returns_named_points_and_a_timeout_returns_what_matched() {
    let r = start().await;
    post(
        &r,
        "/v1/metrics",
        metrics("api", all_five_kinds(1, 1_000)).encode_to_vec(),
    )
    .await;
    let got = api(&r, "/api/wait?signal=metrics&name=requests&timeout=1s").await;
    assert_eq!(got["matched"], true);
    assert_eq!(got["items"][0]["name"], "requests");
    assert_eq!(got["items"][0]["service"], "api");

    let resp = client()
        .get(format!(
            "http://{}/api/wait?signal=metrics&count=99&limit=2&timeout=100ms",
            r.api
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 408);
    let body: Value = serde_json::from_slice(&resp.bytes().await.unwrap()).unwrap();
    assert_eq!(body["matched"], false);
    assert_eq!(body["returned"], 2);
}

#[tokio::test]
async fn counter_series_report_a_rate() {
    use pm::metric::Data;
    let r = start().await;
    let t0 = otelmini::model::now_ns() - 60_000_000_000;
    let second = 1_000_000_000u64;
    let point = |value: i64, start: u64, at: u64| pm::NumberDataPoint {
        start_time_unix_nano: start,
        time_unix_nano: t0 + at * second,
        value: Some(pm::number_data_point::Value::AsInt(value)),
        ..Default::default()
    };
    let sum = |name: &str, temporality: i32, p: pm::NumberDataPoint| {
        metric(
            name,
            Data::Sum(pm::Sum {
                data_points: vec![p],
                aggregation_temporality: temporality,
                is_monotonic: true,
            }),
        )
    };
    // Cumulative: 10, then 40, then a restart that has counted 5.
    for (value, start, at) in [(10, t0, 0), (40, t0, 10), (5, t0 + 15 * second, 20)] {
        let req = metrics("api", vec![sum("cumulative", 2, point(value, start, at))]);
        post(&r, "/v1/metrics", req.encode_to_vec()).await;
    }
    // Delta: 6 over the first ten seconds, 4 over the next ten.
    for (value, start, at) in [(6, t0, 10), (4, t0 + 10 * second, 20)] {
        let req = metrics("api", vec![sum("delta", 1, point(value, start, at))]);
        post(&r, "/v1/metrics", req.encode_to_vec()).await;
    }
    let gauge = Data::Gauge(pm::Gauge {
        data_points: vec![point(1, 0, 0)],
    });
    post(
        &r,
        "/v1/metrics",
        metrics("api", vec![metric("gauge", gauge)]).encode_to_vec(),
    )
    .await;

    let rate = |name: &str| {
        let r = &r;
        let path = format!("/api/series?name={name}");
        async move { api(r, &path).await["items"][0]["rate"].clone() }
    };
    let values = api(&r, "/api/metrics/values").await;
    assert_eq!(values["total"], 3);
    let by_name = |name: &str| {
        values["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["name"] == name)
            .unwrap()
            .clone()
    };
    assert_eq!(by_name("cumulative")["value"], 5);
    assert_eq!(by_name("cumulative")["per_second"], 1.75);
    assert_eq!(by_name("gauge")["value"], 1);
    assert!(by_name("gauge")["per_second"].is_null());
    let text = client()
        .get(format!(
            "http://{}/api/metrics/values?name=cumulative&format=text",
            r.api
        ))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert_eq!(text, "api cumulative 5 1 (1.750/s)\n");

    let c = rate("cumulative").await;
    assert_eq!(c["increase"], 35.0);
    assert_eq!(c["window_s"], 20.0);
    assert_eq!(c["per_second"], 1.75);
    let d = rate("delta").await;
    assert_eq!(d["increase"], 10.0);
    assert_eq!(d["window_s"], 20.0);
    assert_eq!(d["per_second"], 0.5);
    assert!(rate("gauge").await.is_null());
}

#[tokio::test]
async fn fault_can_be_limited_to_one_signal() {
    let r = start().await;
    set_fault(
        &r,
        json!({ "mode": "status", "status": 503, "signal": "traces" }),
    )
    .await;
    let logs = post(&r, "/v1/logs", sample_logs().encode_to_vec()).await;
    assert_eq!(logs.status(), 200);
    let traces = post(&r, "/v1/traces", Vec::new()).await;
    assert_eq!(traces.status(), 503);
    assert_eq!(api(&r, "/api/fault").await["signal"], "traces");

    // Over gRPC the signal comes from the method path.
    let mut grpc = LogsServiceClient::connect(format!("http://{}", r.grpc))
        .await
        .unwrap();
    grpc.export(sample_logs()).await.unwrap();
}

#[tokio::test]
async fn fault_times_can_count_for_each_signal() {
    let r = start().await;
    set_fault(
        &r,
        json!({ "mode": "status", "status": 503, "times": 1, "per_signal": true }),
    )
    .await;
    // Two log requests first: only one of them uses up the logs count.
    for (path, want) in [
        ("/v1/logs", 503),
        ("/v1/logs", 200),
        ("/v1/traces", 503),
        ("/v1/metrics", 503),
        ("/v1/traces", 200),
    ] {
        let resp = post(&r, path, Vec::new()).await;
        assert_eq!(resp.status(), want, "{path}");
    }
    assert_eq!(
        api(&r, "/api/fault").await["remaining"],
        json!({ "logs": 0, "metrics": 0, "traces": 0 })
    );

    for bad in [
        json!({ "mode": "status", "status": 503, "per_signal": true }),
        json!({ "mode": "refuse", "signal": "logs" }),
        json!({ "mode": "hang", "signal": "profiles" }),
    ] {
        let resp = client()
            .put(format!("http://{}/api/fault", r.api))
            .body(bad.to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400, "{bad}");
    }
}

#[tokio::test]
async fn shutdown_answers_requests_in_flight() {
    let r = start().await;
    set_fault(&r, json!({ "mode": "slow", "delay_ms": 1500 })).await;
    let (http, api_addr) = (r.http, r.api);
    let in_flight = tokio::spawn(async move {
        client()
            .post(format!("http://{http}/v1/logs"))
            .header("content-type", PROTOBUF)
            .body(sample_logs().encode_to_vec())
            .send()
            .await
    });
    // The slow fault stores first and then holds the answer back, so
    // the records showing up means the request is in flight.
    let arrived = api(&r, "/api/wait?signal=logs&count=3&timeout=10s").await;
    assert_eq!(arrived["matched"], true);
    assert!(r.shutdown(Duration::from_secs(10)).await, "drained in time");
    let resp = in_flight.await.unwrap().expect("the request was answered");
    assert_eq!(resp.status(), 200);

    let after = client()
        .get(format!("http://{api_addr}/healthz"))
        .send()
        .await;
    assert!(after.is_err(), "the admin port is closed too");
}

#[tokio::test]
async fn shutdown_gives_up_on_a_request_that_never_ends() {
    let r = start().await;
    set_fault(&r, json!({ "mode": "hang", "times": 1 })).await;
    let http = r.http;
    let hung = tokio::spawn(async move {
        client()
            .post(format!("http://{http}/v1/logs"))
            .header("content-type", PROTOBUF)
            .body(sample_logs().encode_to_vec())
            .send()
            .await
    });
    // The fault count dropping means the request has reached it.
    let mut hanging = false;
    for _ in 0..500 {
        if api(&r, "/api/fault").await["remaining"] == 0 {
            hanging = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(hanging, "the request reached the fault");
    let started = Instant::now();
    assert!(!r.shutdown(Duration::from_millis(300)).await);
    assert!(started.elapsed() < Duration::from_secs(3));
    assert!(hung.await.unwrap().is_err());
}

#[tokio::test]
async fn traces_can_be_sorted_by_duration() {
    let r = start().await;
    let ms = 1_000_000u64;
    let now = otelmini::model::now_ns();
    let span = |id: u8, start: u64, len: u64| Span {
        trace_id: vec![id; 16],
        span_id: vec![id; 8],
        name: format!("trace {id}"),
        start_time_unix_nano: now + start * ms,
        end_time_unix_nano: now + (start + len) * ms,
        ..Default::default()
    };
    let req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: resource("api"),
            scope_spans: vec![ScopeSpans {
                // Started in order 1, 2, 3; the middle one is slowest.
                spans: vec![span(1, 0, 10), span(2, 100, 500), span(3, 200, 50)],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    post(&r, "/v1/traces", req.encode_to_vec()).await;
    let names = |v: Value| -> Vec<String> {
        v["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["root_name"].as_str().unwrap().to_owned())
            .collect()
    };
    assert_eq!(
        names(api(&r, "/api/traces").await),
        ["trace 3", "trace 2", "trace 1"]
    );
    assert_eq!(
        names(api(&r, "/api/traces?sort=duration").await),
        ["trace 2", "trace 3", "trace 1"]
    );
    assert_eq!(
        names(api(&r, "/api/traces?sort=duration&limit=1&min_duration=20ms").await),
        ["trace 2"]
    );
}

#[tokio::test]
async fn operations_summarise_spans_by_name() {
    let r = start().await;
    let ms = 1_000_000u64;
    let now = otelmini::model::now_ns();
    let mut n = 0u8;
    let mut span = |name: &str, len: u64, error: bool| {
        n += 1;
        Span {
            trace_id: vec![n; 16],
            span_id: vec![n; 8],
            name: name.to_owned(),
            kind: 2,
            start_time_unix_nano: now,
            end_time_unix_nano: now + len * ms,
            status: Some(opentelemetry_proto::tonic::trace::v1::Status {
                code: if error { 2 } else { 0 },
                ..Default::default()
            }),
            ..Default::default()
        }
    };
    let mut spans: Vec<Span> = (1..=10)
        .map(|i| span("GET /orders", i * 10, i > 8))
        .collect();
    spans.push(span("GET /health", 1, false));
    let req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: resource("api"),
            scope_spans: vec![ScopeSpans {
                spans,
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    post(&r, "/v1/traces", req.encode_to_vec()).await;

    // Durations 10 to 100 ms, median 50: only 100 is twice that.
    let slow = api(&r, "/api/spans/slow?factor=2").await;
    assert_eq!(slow["total"], 1);
    let s = &slow["items"][0];
    assert_eq!(s["name"], "GET /orders");
    assert_eq!(s["duration_ms"], 100.0);
    assert_eq!(s["typical_ms"], 50.0);
    assert_eq!(s["ratio"], 2.0);
    assert_eq!(s["of"], 10);
    assert_eq!(s["trace_id"], "0a".repeat(16));
    // Nothing is three times the median, and one span is not enough
    // to say what is usual for GET /health.
    assert_eq!(api(&r, "/api/spans/slow").await["total"], 0);
    assert_eq!(api(&r, "/api/spans/slow?factor=1.5").await["total"], 3);
    let bad = client()
        .get(format!("http://{}/api/spans/slow?factor=1", r.api))
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status(), 400);

    let ops = api(&r, "/api/operations").await;
    assert_eq!(ops["total"], 2);
    assert_eq!(ops["items"][0]["name"], "GET /health");
    let orders = &ops["items"][1];
    assert_eq!(orders["kind"], "server");
    assert_eq!(orders["count"], 10);
    assert_eq!(orders["errors"], 2);
    assert_eq!(orders["error_rate"], 0.2);
    assert_eq!(
        orders["duration_ms"],
        json!({ "p50": 50.0, "p95": 100.0, "p99": 100.0, "max": 100.0 })
    );
    for sort in ["count", "errors", "duration"] {
        let sorted = api(&r, &format!("/api/operations?sort={sort}&limit=1")).await;
        assert_eq!(sorted["items"][0]["name"], "GET /orders", "{sort}");
    }
    let bad = client()
        .get(format!("http://{}/api/operations?sort=start", r.api))
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status(), 400);
}

#[tokio::test]
async fn logs_are_grouped_by_pattern() {
    let r = start().await;
    let mut records: Vec<LogRecord> = (0..5)
        .map(|i| log(17, &format!("order {i} failed after {}ms", i * 7), vec![]))
        .collect();
    records.push(log(9, "server started", vec![]));
    // A sender that attaches the message template.
    for name in ["ann", "bob"] {
        records.push(log(
            9,
            &format!("hello {name}"),
            vec![kv("{OriginalFormat}", "hello {Name}")],
        ));
    }
    post(&r, "/v1/logs", logs("api", records).encode_to_vec()).await;
    post(
        &r,
        "/v1/logs",
        logs("worker", vec![log(13, "order 99 failed after 3ms", vec![])]).encode_to_vec(),
    )
    .await;

    let p = api(&r, "/api/logs/patterns").await;
    assert_eq!(p["total"], 3);
    let top = &p["items"][0];
    assert_eq!(top["pattern"], "order <n> failed after <n>ms");
    assert_eq!(top["count"], 6);
    assert_eq!(top["severity"], "ERROR");
    assert_eq!(top["services"], json!(["api", "worker"]));
    assert_eq!(top["example"]["body"], "order 99 failed after 3ms");
    assert_eq!(p["items"][1]["pattern"], "hello {Name}");
    assert_eq!(p["items"][1]["count"], 2);

    let errors = api(&r, "/api/logs/patterns?severity=error&limit=1").await;
    assert_eq!(errors["items"][0]["count"], 5);
}

#[tokio::test]
async fn graph_shows_which_service_calls_which() {
    let r = start().await;
    let span = |id: u8, parent: Option<u8>, kind: i32, attrs: Vec<KeyValue>, error: bool| Span {
        trace_id: vec![5; 16],
        span_id: vec![id; 8],
        parent_span_id: parent.map(|p| vec![p; 8]).unwrap_or_default(),
        name: format!("span {id}"),
        kind,
        attributes: attrs,
        start_time_unix_nano: 1_000_000_000,
        end_time_unix_nano: 1_020_000_000,
        status: Some(opentelemetry_proto::tonic::trace::v1::Status {
            code: if error { 2 } else { 0 },
            ..Default::default()
        }),
        ..Default::default()
    };
    let send = |service: &'static str, spans: Vec<Span>| {
        let r = &r;
        async move {
            let req = ExportTraceServiceRequest {
                resource_spans: vec![ResourceSpans {
                    resource: resource(service),
                    scope_spans: vec![ScopeSpans {
                        spans,
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
            };
            post(r, "/v1/traces", req.encode_to_vec()).await;
        }
    };
    // web: server span 1, client span 2 calling api.
    send(
        "web",
        vec![
            span(1, None, 2, vec![], false),
            span(2, Some(1), 3, vec![], false),
        ],
    )
    .await;
    // api: server span 3 answering it, then a database call that fails.
    send(
        "api",
        vec![
            span(3, Some(2), 2, vec![], false),
            span(4, Some(3), 3, vec![kv("db.system", "postgresql")], true),
            // api calling itself: answered, so not an edge to localhost.
            span(
                6,
                Some(3),
                3,
                vec![kv("server.address", "localhost")],
                false,
            ),
            span(7, Some(6), 2, vec![], false),
        ],
    )
    .await;
    // A second call from web to api whose server span never arrived.
    send(
        "web",
        vec![span(8, Some(1), 3, vec![kv("peer.service", "api")], false)],
    )
    .await;

    let g = api(&r, "/api/graph").await;
    assert_eq!(g["services"], json!(["api", "web"]));
    assert_eq!(g["external"], json!(["postgresql"]));
    let edges = g["edges"].as_array().unwrap();
    assert_eq!(edges.len(), 2, "{edges:?}");
    assert_eq!(edges[0]["from"], "api");
    assert_eq!(edges[0]["to"], "postgresql");
    assert_eq!(edges[0]["external"], true);
    assert_eq!(edges[0]["errors"], 1);
    assert_eq!(edges[1]["from"], "web");
    assert_eq!(edges[1]["to"], "api");
    // Both calls on one edge, and api is not external: it sent spans.
    assert_eq!(edges[1]["external"], false);
    assert_eq!(edges[1]["calls"], 2);
    assert_eq!(edges[1]["duration_ms"]["p50"], 20.0);
}

#[tokio::test]
async fn diff_reports_what_is_new_since_a_cursor() {
    let r = start().await;
    let spans = |service: &str, id: u8, name: &str, error: bool| ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: resource(service),
            scope_spans: vec![ScopeSpans {
                spans: vec![Span {
                    trace_id: vec![id; 16],
                    span_id: vec![id; 8],
                    name: name.to_owned(),
                    status: Some(opentelemetry_proto::tonic::trace::v1::Status {
                        code: if error { 2 } else { 0 },
                        ..Default::default()
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    // Before: api logs two things and one operation already fails.
    let before = vec![
        log(9, "request 1 served", vec![]),
        log(17, "cache miss for key 7", vec![]),
    ];
    post(&r, "/v1/logs", logs("api", before).encode_to_vec()).await;
    post(
        &r,
        "/v1/logs",
        logs("batch", vec![log(9, "tick", vec![])]).encode_to_vec(),
    )
    .await;
    post(
        &r,
        "/v1/traces",
        spans("api", 1, "GET /old", true).encode_to_vec(),
    )
    .await;
    let cursor = api(&r, "/api/stats").await["last_seq"].as_u64().unwrap();

    // Nothing has happened since.
    let quiet = api(&r, &format!("/api/diff?after_seq={cursor}")).await;
    assert_eq!(quiet["records"]["logs"], 0);
    assert_eq!(quiet["new_log_patterns"]["total"], 0);
    assert_eq!(quiet["quiet_services"]["items"], json!(["api", "batch"]));
    // The cursor it hands back is the one it compared up to.
    assert_eq!(quiet["last_seq"], cursor);

    // After: a known pattern again, a new error, a new failing
    // operation, a new service and a new metric. batch says nothing.
    let after = vec![
        log(9, "request 2 served", vec![]),
        log(17, "payment 31 declined", vec![]),
        log(9, "warming up", vec![]),
    ];
    post(&r, "/v1/logs", logs("api", after).encode_to_vec()).await;
    post(
        &r,
        "/v1/traces",
        spans("api", 2, "GET /old", true).encode_to_vec(),
    )
    .await;
    post(
        &r,
        "/v1/traces",
        spans("api", 3, "POST /pay", true).encode_to_vec(),
    )
    .await;
    post(
        &r,
        "/v1/traces",
        spans("mailer", 4, "send", false).encode_to_vec(),
    )
    .await;
    post(
        &r,
        "/v1/metrics",
        metrics("api", all_five_kinds(1, 1_000)).encode_to_vec(),
    )
    .await;

    let d = api(&r, &format!("/api/diff?after_seq={cursor}")).await;
    assert_eq!(d["records"]["logs"], 3);
    assert_eq!(d["records"]["error_logs"], 1);
    assert_eq!(d["records"]["error_spans"], 2);
    let patterns: Vec<&str> = d["new_log_patterns"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["pattern"].as_str().unwrap())
        .collect();
    // The error first; "request <n> served" was seen before.
    assert_eq!(patterns, ["payment <n> declined", "warming up"]);
    let failing = &d["new_failing_operations"];
    assert_eq!(failing["total"], 1);
    assert_eq!(failing["items"][0]["name"], "POST /pay");
    assert_eq!(failing["items"][0]["trace_id"], "03".repeat(16));
    assert_eq!(d["new_metrics"]["total"], 5);
    assert!(failing["items"][0]["kind"].is_string());
    assert_eq!(d["new_services"]["items"], json!(["mailer"]));
    assert_eq!(d["quiet_services"]["items"], json!(["batch"]));
    // Every list is cut to the limit and says how many there were.
    let all = api(&r, "/api/diff?after_seq=0&limit=1").await;
    assert_eq!(all["new_services"]["total"], 3);
    assert_eq!(all["new_services"]["items"], json!(["api"]));
    assert!(d["last_seq"].as_u64().unwrap() > cursor);

    let get_text = |path: String| {
        let r = &r;
        async move {
            let resp = client()
                .get(format!("http://{}{path}", r.api))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.headers()["content-type"], "text/plain; charset=utf-8");
            resp.text().await.unwrap()
        }
    };
    let lines = get_text(format!("/api/diff?after_seq={cursor}&format=text")).await;
    assert!(
        lines.starts_with(&format!(
            "since seq {cursor}: logs 3 (1 errors), spans 3 (2 errors)"
        )),
        "{lines}"
    );
    assert!(
        lines.contains("\nnew log patterns (2):\n  ERROR x1 api payment <n> declined\n"),
        "{lines}"
    );
    assert!(
        lines.contains(&format!("  api POST /pay x1 trace={}\n", "03".repeat(16))),
        "{lines}"
    );
    assert!(lines.contains("\nnew services (1): mailer\n"), "{lines}");
    assert!(lines.contains("\nquiet services (1): batch\n"), "{lines}");

    let first_look = get_text("/api/overview?format=text".to_owned()).await;
    assert!(
        first_look.contains("api: logs 5 (2 errors, 0 warnings), spans 3 (3 errors), traces 3 (3 errors), metrics 5 ("),
        "{first_look}"
    );
    assert!(
        first_look.contains("\nrecent error logs:\n"),
        "{first_look}"
    );
    assert!(first_look.contains("payment 31 declined"), "{first_look}");
    assert!(
        first_look.contains("\nrecent error traces:\n"),
        "{first_look}"
    );
    assert!(!first_look.contains("fault:"), "{first_look}");

    let scoped = api(
        &r,
        &format!("/api/diff?after_seq={cursor}&service=mailer&limit=1"),
    )
    .await;
    assert_eq!(scoped["records"]["logs"], 0);
    assert_eq!(scoped["new_services"]["items"], json!(["mailer"]));

    let missing = client()
        .get(format!("http://{}/api/diff", r.api))
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), 400);
}

#[tokio::test]
async fn expect_passes_or_fails_with_reasons() {
    let r = start().await;
    post(&r, "/v1/logs", sample_logs().encode_to_vec()).await;
    post(
        &r,
        "/v1/metrics",
        metrics("api", all_five_kinds(10, 1_000)).encode_to_vec(),
    )
    .await;
    let expect = |query: &'static str| {
        let r = &r;
        async move {
            let resp = client()
                .get(format!("http://{}/api/expect?{query}", r.api))
                .send()
                .await
                .unwrap();
            let status = resp.status().as_u16();
            let body: Value = serde_json::from_slice(&resp.bytes().await.unwrap()).unwrap();
            (status, body)
        }
    };

    // With no bound, something must match.
    assert_eq!(expect("signal=logs&service=api").await.0, 200);
    assert_eq!(expect("signal=logs&service=nobody").await.0, 417);
    // Exactly three logs, and no log above error.
    assert_eq!(expect("signal=logs&min=3&max=3").await.0, 200);
    assert_eq!(expect("signal=logs&severity=fatal&max=0").await.0, 200);

    let (status, body) = expect("signal=logs&severity=error&max=0").await;
    assert_eq!(status, 417);
    assert_eq!(body["pass"], false);
    assert_eq!(body["count"], 1);
    assert_eq!(body["failures"][0], "1 matched, expected at most 0");
    // The offending record comes with the failure.
    assert_eq!(body["items"][0]["body"], "db Timeout after 5s");

    // Metric values: the counter is at 10 for one route and 1 for the
    // other, and every matching series has to be within the bounds.
    assert_eq!(
        expect("signal=metrics&name=requests&attr=route%3D/a&value_min=10")
            .await
            .0,
        200
    );
    assert_eq!(
        expect("signal=metrics&name=requests&value_min=1&value_max=10")
            .await
            .0,
        200
    );
    let (status, body) = expect("signal=metrics&name=requests&value_min=10").await;
    assert_eq!(status, 417);
    assert_eq!(body["failures"].as_array().unwrap().len(), 1);
    assert_eq!(body["failures"][0], "api requests{route=/b} is 1");
    // A histogram has no single value.
    assert_eq!(
        expect("signal=metrics&name=latency&value_min=1").await.0,
        417
    );
    // No such metric: the count check fails.
    assert_eq!(expect("signal=metrics&name=nope&value_min=1").await.0, 417);

    assert_eq!(expect("signal=logs&value_min=1").await.0, 400);
    // A bound that is not a number must not pass everything.
    assert_eq!(
        expect("signal=metrics&name=requests&value_max=NaN").await.0,
        400
    );
    assert_eq!(
        expect("signal=metrics&name=requests&value_max=inf").await.0,
        400
    );

    // Integers beyond what a float holds are compared exactly.
    let big = metric(
        "big",
        pm::metric::Data::Gauge(pm::Gauge {
            data_points: vec![number_point(9_007_199_254_740_993, 0, vec![])],
        }),
    );
    post(&r, "/v1/metrics", metrics("api", vec![big]).encode_to_vec()).await;
    let (status, body) = expect("signal=metrics&name=big&value_max=9007199254740992").await;
    assert_eq!(status, 417, "{body}");
    assert_eq!(body["failures"][0], "api big is 9007199254740993");
    assert_eq!(
        expect("signal=metrics&name=big&value_max=9007199254740993")
            .await
            .0,
        200
    );
    assert_eq!(expect("min=1").await.0, 400);
}

#[tokio::test]
async fn a_very_deep_trace_is_cut_into_pieces_and_not_nested_without_end() {
    let r = start().await;
    let depth = 3000u32;
    let id = |n: u32| {
        let mut v = vec![0u8; 8];
        v[4..].copy_from_slice(&(n + 1).to_be_bytes());
        v
    };
    let spans = (0..depth)
        .map(|n| Span {
            trace_id: vec![8; 16],
            span_id: id(n),
            parent_span_id: if n == 0 { Vec::new() } else { id(n - 1) },
            name: format!("level {n}"),
            start_time_unix_nano: 1_000_000 + u64::from(n),
            end_time_unix_nano: 9_000_000,
            ..Default::default()
        })
        .collect();
    let req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: resource("api"),
            scope_spans: vec![ScopeSpans {
                spans,
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    post(&r, "/v1/traces", req.encode_to_vec()).await;

    let path = format!("/api/traces/{}", "08".repeat(16));
    let t = api(&r, &path).await;
    let tree = t["tree"].as_array().unwrap();
    // 3000 levels in pieces of 50.
    assert_eq!(tree.len(), 60);
    assert!(tree[0].get("continues").is_none());
    assert_eq!(tree[1]["name"], "level 50");
    assert_eq!(tree[1]["continues"], "0000000000000032");
    assert!(tree[1].get("orphan").is_none());
    assert_eq!(t["spans"].as_array().unwrap().len(), 3000);

    let text = client()
        .get(format!("http://{}{path}?format=text", r.api))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert_eq!(text.lines().count(), 3001);
}

#[tokio::test]
async fn overview_judges_a_trace_whole_when_filtered_by_service() {
    let r = start().await;
    let span = |id: u8, parent: Option<u8>, error: bool| Span {
        trace_id: vec![6; 16],
        span_id: vec![id; 8],
        parent_span_id: parent.map(|p| vec![p; 8]).unwrap_or_default(),
        name: format!("span {id}"),
        status: Some(opentelemetry_proto::tonic::trace::v1::Status {
            code: if error { 2 } else { 0 },
            ..Default::default()
        }),
        ..Default::default()
    };
    // web is fine itself; the error is in api, further down the trace.
    for (service, s) in [
        ("web", span(1, None, false)),
        ("api", span(2, Some(1), true)),
    ] {
        let req = ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: resource(service),
                scope_spans: vec![ScopeSpans {
                    spans: vec![s],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        post(&r, "/v1/traces", req.encode_to_vec()).await;
    }
    let o = api(&r, "/api/overview?service=web").await;
    let web = &o["services"][0];
    assert_eq!(web["spans"], json!({ "total": 1, "errors": 0 }));
    assert_eq!(web["traces"], json!({ "total": 1, "errors": 1 }));
    let trace = &o["recent_error_traces"][0];
    assert_eq!(trace["span_count"], 2);
    assert_eq!(trace["root_name"], "span 1");
}

#[tokio::test]
async fn attributes_lists_keys_with_their_common_values() {
    let r = start().await;
    let records = vec![
        log(9, "a", vec![kv("db", "orders"), kv("region", "eu")]),
        log(9, "b", vec![kv("db", "orders")]),
        log(9, "c", vec![kv("db", "users")]),
    ];
    post(&r, "/v1/logs", logs("api", records).encode_to_vec()).await;

    let a = api(&r, "/api/attributes?signal=logs").await;
    assert_eq!(a["records"], 3);
    let db = &a["attributes"][0];
    assert_eq!(db["key"], "db");
    assert_eq!(db["count"], 3);
    assert_eq!(db["distinct"], 2);
    assert_eq!(db["values"][0], json!({ "value": "orders", "count": 2 }));
    assert_eq!(a["attributes"][1]["key"], "region");
    let resource: Vec<&str> = a["resource"]
        .as_array()
        .unwrap()
        .iter()
        .map(|k| k["key"].as_str().unwrap())
        .collect();
    assert_eq!(resource, ["deployment", "service.name"]);

    // Filters narrow what is summarised; limit is values per key.
    let eu = api(&r, "/api/attributes?signal=logs&attr=region&limit=1").await;
    assert_eq!(eu["records"], 1);
    assert_eq!(eu["attributes"][0]["values"].as_array().unwrap().len(), 1);

    let none = client()
        .get(format!("http://{}/api/attributes", r.api))
        .send()
        .await
        .unwrap();
    assert_eq!(none.status(), 400);
}

#[tokio::test]
async fn exceptions_are_grouped_by_type_and_message() {
    use opentelemetry_proto::tonic::trace::v1::span::Event;
    let r = start().await;
    let failing = |id: u8, message: &str, stack: &str| Span {
        trace_id: vec![id; 16],
        span_id: vec![id; 8],
        name: "GET /orders".to_owned(),
        start_time_unix_nano: 1_000_000_000 + u64::from(id),
        end_time_unix_nano: 2_000_000_000,
        events: vec![Event {
            name: "exception".to_owned(),
            time_unix_nano: 1_500_000_000 + u64::from(id),
            attributes: vec![
                kv("exception.type", "TimeoutError"),
                kv("exception.message", message),
                kv("exception.stacktrace", stack),
            ],
            ..Default::default()
        }],
        ..Default::default()
    };
    let stack: String = (0..40).map(|i| format!("  at frame{i}\n")).collect();
    let req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: resource("api"),
            scope_spans: vec![ScopeSpans {
                spans: vec![
                    failing(1, "query 17 timed out after 5000ms", &stack),
                    failing(2, "query 99 timed out after 5001ms", &stack),
                ],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    post(&r, "/v1/traces", req.encode_to_vec()).await;
    // An exception reported through a log record.
    let from_log = log(
        17,
        "unhandled",
        vec![
            kv("exception.type", "KeyError"),
            kv("exception.message", "no such key"),
        ],
    );
    post(&r, "/v1/logs", logs("api", vec![from_log]).encode_to_vec()).await;

    let e = api(&r, "/api/exceptions").await;
    assert_eq!(e["total"], 2);
    let top = &e["items"][0];
    assert_eq!(top["type"], "TimeoutError");
    assert_eq!(top["count"], 2);
    assert_eq!(top["pattern"], "query <n> timed out after <n>ms");
    // The example is the latest one, with the top of its stack.
    assert_eq!(top["example"]["message"], "query 99 timed out after 5001ms");
    assert_eq!(top["example"]["trace_id"], "02".repeat(16));
    assert_eq!(top["example"]["span"], "GET /orders");
    let shown = top["example"]["stacktrace"].as_str().unwrap();
    assert_eq!(shown.lines().count(), 12);
    let other = &e["items"][1];
    assert_eq!(other["type"], "KeyError");
    assert!(other["example"]["span"].is_null());
    assert!(other["example"]["trace_id"].is_null());

    assert_eq!(api(&r, "/api/exceptions?service=nobody").await["total"], 0);

    let lines = client()
        .get(format!("http://{}/api/exceptions?format=text", r.api))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let mut it = lines.lines();
    assert_eq!(
        it.next(),
        Some("x2 api TimeoutError: query 99 timed out after 5001ms")
    );
    let second = it.next().unwrap();
    assert!(second.starts_with("  last "), "{second}");
    assert!(
        second.ends_with(&format!(" in GET /orders trace={}", "02".repeat(16))),
        "{second}"
    );
    assert_eq!(it.next(), Some("  |   at frame0"));
    assert!(
        lines.contains("\nx1 api KeyError: no such key\n"),
        "{lines}"
    );
}

#[tokio::test]
async fn a_fault_can_be_limited_to_one_service() {
    let r = start().await;
    set_fault(
        &r,
        json!({ "mode": "status", "status": 503, "service": "api", "times": 4 }),
    )
    .await;
    let one = |service: &str| logs(service, vec![log(9, "hello", vec![])]);

    // Another service is stored and does not use up the count.
    assert_eq!(
        post(&r, "/v1/logs", one("web").encode_to_vec())
            .await
            .status(),
        200
    );
    assert_eq!(api(&r, "/api/fault").await["remaining"], 4);

    // api is refused however it sends: protobuf, gzip, JSON, gRPC.
    assert_eq!(
        post(&r, "/v1/logs", one("api").encode_to_vec())
            .await
            .status(),
        503
    );
    let gz = client()
        .post(format!("http://{}/v1/logs", r.http))
        .header("content-type", "application/x-protobuf")
        .header("content-encoding", "gzip")
        .body(gzip(&one("api").encode_to_vec()))
        .send()
        .await
        .unwrap();
    assert_eq!(gz.status(), 503);
    let body = json!({ "resourceLogs": [{
        "resource": { "attributes": [
            { "key": "service.name", "value": { "stringValue": "api" } }
        ] },
        "scopeLogs": [{ "logRecords": [{ "body": { "stringValue": "hello" } }] }]
    }] });
    let as_json = client()
        .post(format!("http://{}/v1/logs", r.http))
        .header("content-type", "application/json")
        .body(body.to_string())
        .send()
        .await
        .unwrap();
    assert_eq!(as_json.status(), 503);
    let mut grpc = LogsServiceClient::connect(format!("http://{}", r.grpc))
        .await
        .unwrap();
    grpc.export(one("web")).await.expect("web gets through");
    let refused = grpc.export(one("api")).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Unavailable);

    // Four refusals used up; api gets through now.
    assert_eq!(
        post(&r, "/v1/logs", one("api").encode_to_vec())
            .await
            .status(),
        200
    );
    let stored = api(&r, "/api/logs").await;
    let services: Vec<&str> = stored["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|l| l["resource"]["service.name"].as_str().unwrap_or(""))
        .collect();
    assert_eq!(stored["total"], 3, "{services:?}");

    for bad in [
        json!({ "mode": "refuse", "service": "api" }),
        // A redirect to nowhere.
        json!({ "mode": "redirect", "location": "" }),
    ] {
        let resp = client()
            .put(format!("http://{}/api/fault", r.api))
            .body(bad.to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400, "{bad}");
    }
}

#[tokio::test]
async fn exceptions_are_placed_by_when_they_happened() {
    use opentelemetry_proto::tonic::trace::v1::span::Event;
    let r = start().await;
    let s = 1_000_000_000u64;
    // A span that starts at 10 s and fails at 70 s, then again at 80 s
    // in another span, that time with no stack trace.
    let failing = |id: u8, at: u64, stack: Option<&str>| {
        let mut attributes = vec![
            kv("exception.type", "TimeoutError"),
            kv("exception.message", "gave up"),
        ];
        attributes.extend(stack.map(|t| kv("exception.stacktrace", t)));
        Span {
            trace_id: vec![id; 16],
            span_id: vec![id; 8],
            name: "job".to_owned(),
            start_time_unix_nano: 10 * s,
            end_time_unix_nano: 90 * s,
            events: vec![Event {
                name: "exception".to_owned(),
                time_unix_nano: at * s,
                attributes,
                ..Default::default()
            }],
            ..Default::default()
        }
    };
    let req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: resource("api"),
            scope_spans: vec![ScopeSpans {
                spans: vec![failing(1, 70, Some("at frame0")), failing(2, 80, None)],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    post(&r, "/v1/traces", req.encode_to_vec()).await;

    let minute = "1970-01-01T00:01:00Z";
    // Both happened after the first minute, though their spans began in it.
    assert_eq!(
        api(&r, &format!("/api/exceptions?until={minute}")).await["total"],
        0
    );
    let after = api(&r, &format!("/api/exceptions?since={minute}")).await;
    assert_eq!(after["items"][0]["count"], 2);
    // The example is the later one, which has no stack trace: the
    // earlier one's must not be shown with it.
    assert_eq!(after["items"][0]["example"]["trace_id"], "02".repeat(16));
    assert!(after["items"][0]["example"]["stacktrace"].is_null());
}

#[tokio::test]
async fn a_service_fault_leaves_other_requests_as_they_were() {
    let r = start_with(Limits {
        max_body_bytes: 1024,
        max_decompressed_bytes: 4096,
    })
    .await;
    set_fault(
        &r,
        json!({ "mode": "status", "status": 503, "service": "api", "times": 1 }),
    )
    .await;

    // Too large to look into: refused and counted the usual way.
    let too_big = post(&r, "/v1/logs", vec![0; 2048]).await;
    assert_eq!(too_big.status(), 413);
    let status = otelmini::status::RpcStatus::decode(too_big.bytes().await.unwrap()).unwrap();
    assert_eq!(status.code, 8);
    let stats = api(&r, "/api/stats").await;
    assert_eq!(stats["signals"]["logs"]["total"]["rejected_requests"], 1);

    // api is named but sends nothing; the records are web's.
    let mut mixed = logs("web", vec![log(9, "hello", vec![])]);
    mixed
        .resource_logs
        .extend(logs("api", vec![]).resource_logs);
    assert_eq!(
        post(&r, "/v1/logs", mixed.encode_to_vec()).await.status(),
        200
    );
    assert_eq!(api(&r, "/api/fault").await["remaining"], 1);

    // A metric with no data points stores nothing for api either.
    let hollow = metric(
        "hollow",
        pm::metric::Data::Gauge(pm::Gauge {
            data_points: vec![],
        }),
    );
    let sent = post(
        &r,
        "/v1/metrics",
        metrics("api", vec![hollow]).encode_to_vec(),
    )
    .await;
    assert_eq!(sent.status(), 200);
    assert_eq!(api(&r, "/api/fault").await["remaining"], 1);

    // Just over the limit: 413 for api as for anyone, not the fault.
    let padded = logs("api", vec![log(9, &"x".repeat(1024), vec![])]).encode_to_vec();
    assert!(padded.len() > 1024 && padded.len() < 1200);
    let over = client()
        .post(format!("http://{}/v1/logs", r.http))
        .header("content-type", "application/x-protobuf")
        .body(padded[..1027].to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(over.status(), 413);
    assert_eq!(api(&r, "/api/fault").await["remaining"], 1);

    let one = logs("api", vec![log(9, "hello", vec![])]).encode_to_vec();
    assert_eq!(post(&r, "/v1/logs", one.clone()).await.status(), 503);
    assert_eq!(post(&r, "/v1/logs", one).await.status(), 200);
}

#[tokio::test]
async fn the_page_is_served_on_the_admin_port_only() {
    let r = start().await;
    let page = client()
        .get(format!("http://{}/", r.api))
        .send()
        .await
        .unwrap();
    assert_eq!(page.status(), 200);
    assert_eq!(page.headers()["content-type"], "text/html; charset=utf-8");
    // Telemetry is untrusted text: the page may load nothing from
    // elsewhere and talk only to this port.
    let policy = page.headers()["content-security-policy"].to_str().unwrap();
    assert!(policy.contains("default-src 'none'"), "{policy}");
    assert!(policy.contains("connect-src 'self'"), "{policy}");
    let body = page.text().await.unwrap();
    assert!(body.starts_with("<!doctype html>"));
    // It reads the API by these paths; a renamed route must fail here.
    for path in [
        "/api/overview",
        "/api/logs/patterns",
        "/api/traces/",
        "/api/spans/slow",
        "/api/metrics/values",
        "/api/series",
        "/api/exceptions",
        "/api/diff",
        "/api/fault",
        "/api/reset",
    ] {
        assert!(body.contains(path), "the page no longer calls {path}");
    }
    assert!(!body.contains("innerHTML"), "data must go in as text");

    let otlp = client()
        .get(format!("http://{}/", r.http))
        .send()
        .await
        .unwrap();
    assert_eq!(otlp.status(), 404);
}

#[tokio::test]
async fn wait_caps_an_absurd_timeout() {
    let r = start().await;
    post(&r, "/v1/logs", sample_logs().encode_to_vec()).await;
    let waited = api(&r, "/api/wait?signal=logs&count=3&timeout=500000000000y").await;
    assert_eq!(waited["matched"], true);
}
