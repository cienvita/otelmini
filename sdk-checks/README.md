# SDK checks

The tests in `tests/` send OTLP built from the generated protobuf types.
These checks send it from real OpenTelemetry SDKs instead, to catch what
hand-built requests do not: how an SDK names things, what it leaves unset,
and how it compresses and frames a request.

## Run

    python sdk-checks/run.py
    python sdk-checks/run.py --only go,rust

Needs Python 3 and the toolchain of each SDK: `dotnet`, `go`, `cargo`. A
language whose toolchain is missing is reported as skipped, or fails the
run with `--require-all`, which is what CI uses. The script
builds otelmini and the senders, starts otelmini on ports 14317 to 14319,
runs every sender once over gRPC and once over HTTP, and asserts through
the query API. It exits non-zero if a check fails.

The first run downloads the SDK packages.

## What each sender does

`dotnet/`, `go/` and `rust/` are the same scenario written three times.
Each takes `<grpc|http> <host:port>` and reports as `<sdk>-<transport>`,
for example `go-grpc`.

| Signal | Sent |
| --- | --- |
| Traces | A server span `GET /orders` with a client child `SELECT orders`, which has an `exception` event and error status `connection reset` |
| Logs | One INFO and one ERROR record, emitted inside the trace |
| Metrics | Counter `requests` = 3 with `route=/orders`, observable gauge `queue_depth` = 7, histogram `latency` and exponential histogram `payload` with four values each |

Go and Rust send gzip compressed. The .NET exporter has no compression
option, so it sends uncompressed.

## What is asserted

* Traces: one trace of two spans, parent and child linked, span kinds,
  error status and message, the event, `service.version` on the resource
  and the scope name.
* Logs: two records, one at error severity with the expected body, body
  search, and the trace id of the surrounding span on both.
* Metrics: the four names with their kinds, the counter value, attribute
  and monotonic flag, the gauge value, and count and sum of both
  histograms with a median inside the recorded range.
* Compression: `compressed_requests` in `/api/stats` rises for Go and
  Rust and does not for .NET.
* otelmini rejected no request and no record.

Not covered: summary points, which current SDKs do not produce, delta
temporality, OTLP/HTTP with JSON, and the fault modes.

## Results

Run on 2026-12-24, Windows 11, against otelmini 0.1.0.

| SDK | Version | Toolchain |
| --- | --- | --- |
| .NET | OpenTelemetry 1.22.0 | .NET SDK 10.0.405 |
| Go | otel 1.48.0, otlplog exporters 0.24.0 | go 1.27.3 |
| Rust | opentelemetry 0.33.1 | rustc 1.99.1 |

| sdk | transport | logs | traces | metrics | gzip | result |
| --- | --- | --- | --- | --- | --- | --- |
| dotnet | grpc | ok | ok | ok | no | pass |
| dotnet | http | ok | ok | ok | no | pass |
| go | grpc | ok | ok | ok | yes | pass |
| go | http | ok | ok | ok | yes | pass |
| rust | grpc | ok | ok | ok | yes | pass |
| rust | http | ok | ok | ok | yes | pass |

No request and no record was rejected, and otelmini needed no change to
pass.

Things the runs showed that are worth knowing when querying:

* .NET sets the severity text to the `LogLevel` name (`Information`,
  `Error`), not the OTLP short name. Filter with `severity=`, which uses
  the number.
* .NET puts the message template in a `{OriginalFormat}` attribute and
  the arguments in attributes of their own.
* All three default to cumulative temporality.
* Go's `RecordError` adds the `exception` event with an
  `exception.message` attribute.
