# otelmini

An OTLP collector for development and test environments. It accepts logs,
metrics and traces over OTLP/HTTP and OTLP/gRPC, keeps them in memory, and
answers questions about them over a JSON API. It also has test hooks:
runtime fault modes, a reset call, and a call that waits for records to
arrive.

It does not forward, sample, batch or alert, and it has no TLS or
authentication. Do not expose it beyond a development network.

## Run

    cargo run --release

| Port | Use |
| --- | --- |
| 4317 | OTLP/gRPC, plain text |
| 4318 | OTLP/HTTP: `POST /v1/logs`, `/v1/metrics`, `/v1/traces` |
| 4319 | Query API and test hooks |

It listens on `127.0.0.1`. Pass `--bind 0.0.0.0` to accept senders in
containers or on other hosts. `--help` lists the port, retention and size
limit options. Its own log is one JSON object per line on stderr.

Point an SDK at it with the usual variables:

    OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317   # gRPC
    OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318   # http/protobuf

## Ingest

OTLP/HTTP takes `application/x-protobuf` and `application/json`, with
optional `Content-Encoding: gzip`. OTLP/gRPC takes gzip as well.

| Outcome | HTTP | gRPC |
| --- | --- | --- |
| Stored | 200 with the Export response | OK |
| Some records refused | 200 with `partial_success` | OK with `partial_success` |
| Body cannot be decoded | 400 | INTERNAL |
| Unsupported content type or encoding | 415 | - |
| Body over a size limit | 413 | RESOURCE_EXHAUSTED or OUT_OF_RANGE |

Records refused inside an otherwise good request: spans without a 16 byte
trace id and 8 byte span id, log records whose ids have the wrong length,
and metrics with an empty name. Each refused request and each partial
refusal writes a log line with the reason.

Size limits are `--max-body-bytes` for the body as sent and
`--max-decompressed-bytes` for the body after gzip.

All five metric point kinds are stored: sum, gauge, histogram, exponential
histogram and summary, with exemplars.

## Storage

One ring buffer per signal. `--max-records` (default 100000) bounds each
buffer and the oldest record is dropped first. `--max-age` additionally
drops records by age. Nothing is written to disk.

## Query API

All on port 4319, all `GET`, all JSON. A parameter an endpoint does not
take is a 400, so a misspelled filter cannot match everything.

| Endpoint | Returns |
| --- | --- |
| `/api/logs` | Log records |
| `/api/spans` | Spans |
| `/api/traces` | One summary per trace, newest first: root, services, span count, duration, status |
| `/api/traces/{trace_id}` | The summary and every span of one trace |
| `/api/metrics` | Metric names per service, with kind, unit and series count |
| `/api/series` | Series of a metric by attribute set: latest point and recent points |
| `/api/services` | Last-seen time and record counts per `service.name` |
| `/api/stats` | Counters per signal and per sender address, stored counts, fault mode |
| `/healthz`, `/readyz` | 200 when up |

Filters, where they apply:

| Parameter | Meaning |
| --- | --- |
| `service` | `service.name` equals |
| `since`, `until` | RFC 3339 time, or a duration such as `5m` meaning that long ago |
| `attr=key=value` | Record attribute equals. Repeatable |
| `resource=key=value` | Resource attribute equals. Repeatable |
| `limit` | Most recent N. Default 100 |
| `severity` | Logs: at least this level, as a name (`warn`) or number |
| `q` | Logs: body contains, case insensitive |
| `trace_id`, `span_id` | Logs and spans |
| `name` | Span name or metric name equals |
| `kind`, `status` | Spans: `server`, `client`, ...; `unset`, `ok`, `error` |
| `quantile` | Series: comma separated, default `0.5,0.95,0.99` |
| `points` | Series: recent points per series. Default 100, 0 for latest only |
| `within` | Services: adds `active`, true if seen within this duration |

`/api/traces` lists a trace when any of its spans matches the filters.
`status` there applies to the whole trace, which is `error` if any span
is.

Histogram and exponential histogram points carry `count`, `sum` and a
`quantiles` object estimated by linear interpolation inside the bucket.
Cumulative series report `resets`, the number of times the start time
moved forward among the stored points.

Examples:

    curl 'localhost:4319/api/logs?service=api&severity=error&since=5m'
    curl 'localhost:4319/api/logs?q=timeout&attr=db=orders'
    curl 'localhost:4319/api/traces?service=api&status=error'
    curl 'localhost:4319/api/series?name=http.server.duration&quantile=0.95'
    curl 'localhost:4319/api/services?within=1m'

## Test hooks

### Wait

    GET /api/wait?signal=logs&count=3&timeout=10s&service=api&severity=error

Returns 200 as soon as `count` stored records match, or 408 after
`timeout` (default 10s). `signal` is `logs`, `traces` (counts spans) or
`metrics` (counts data points), and the filters are those of the matching
query endpoint. `curl -f` turns the 408 into a non-zero exit.

### Reset

    POST /api/reset

Clears stored records, counters and last-seen times, and the fault mode.

### Faults

    PUT    /api/fault     set, with a JSON body
    GET    /api/fault     show
    DELETE /api/fault     back to normal

Faults apply to both OTLP listeners and never to port 4319.

| Body | Effect |
| --- | --- |
| `{"mode":"refuse"}` | Close the listening sockets; connects are refused |
| `{"mode":"hang"}` | Accept the request and never answer |
| `{"mode":"slow","delay_ms":2000}` | Store the data, then delay the response |
| `{"mode":"close"}` | Start a response and drop the connection mid-body |
| `{"mode":"status","status":503,"retry_after_s":1}` | Answer 429 or 503 with `Retry-After`, storing nothing |
| `{"mode":"redirect","location":"http://..."}` | Answer 307 with `Location`, storing nothing |

Add `"times": N` to apply a fault to the next N requests and then return
to normal, for example to test that a sender retries. It does not apply
to `refuse`.

Over gRPC, `status` becomes RESOURCE_EXHAUSTED for 429 and UNAVAILABLE
otherwise, with a `RetryInfo` detail when `retry_after_s` is set.

Setting or clearing a fault drops every open OTLP connection, so the new
mode applies to senders that hold a keep-alive connection. A request in
flight at that moment fails.

## Limits of the counters

A gRPC request that tonic refuses before the service runs (undecodable or
over the size limit) is counted as a rejected request with 0 bytes,
because the body size is not available at that point.

## Build and test

    cargo build
    cargo test
    cargo clippy --all-targets

The tests start the collector on free ports and send it OTLP over both
transports. `otelmini::start` is public, so a Rust test in another crate
can do the same.
