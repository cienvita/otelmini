# otelmini reference

Ports and startup options are in the README.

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

An HTTP error carries a `google.rpc.Status` body in the encoding of the
request.

Records refused inside an otherwise good request: spans without a 16 byte
trace id and 8 byte span id, log records whose ids have the wrong length,
and metrics with an empty name. Each refused request and each partial
refusal writes a log line with the reason.

Size limits are `--max-body-bytes` for the body as sent and
`--max-decompressed-bytes` for the body after gzip, on both transports.

In OTLP/JSON a non-finite double written as a string (`"NaN"`,
`"Infinity"`) is not accepted and fails the whole request with 400.

All five metric point kinds are stored: sum, gauge, histogram, exponential
histogram and summary, with exemplars.

## Storage

One ring buffer per signal. `--max-records` (default 100000) bounds each
buffer and the oldest record is dropped first. `--max-age` additionally
drops records by age. Nothing is written to disk.

## Shutdown

On Ctrl-C or SIGTERM the OTLP ports stop accepting connections, requests
already in flight get up to five seconds to be answered, and the process
exits. Stored records are not kept.

## JSON Lines files

`--jsonl-dir <dir>` also writes everything received to files, one JSON
object per line, for reading with grep, jq and tail. Off by default.

| File | One line per |
| --- | --- |
| `logs.jsonl` | Log record, as `/api/logs` returns it |
| `spans.jsonl` | Span, as `/api/spans` returns it |
| `metrics.jsonl` | Data point, with its metric name, kind and attributes |
| `rejected.jsonl` | Refused request or partial refusal, with the reason |

    jq -c 'select(.severity_number >= 17) | {time, service, body}' logs.jsonl
    grep -h 4bf92f3577b34da6a3ce929d0e0e4736 logs.jsonl spans.jsonl
    tail -f rejected.jsonl

The files are appended to across restarts and are emptied by
`POST /api/reset`. A file that would pass `--jsonl-max-bytes` (default
64 MiB) is renamed to `<name>.1`, replacing the previous one, and started
again. The files and the ring buffers are bounded separately, so a file
can hold records the API has already dropped, and the reverse.

## Page

`GET /` on the admin port serves a page for people. It is a client of
the query API and the test hooks below and has no data of its own, so
anything it shows can be fetched the same way. The service and time
selectors at the top apply to every view; "Changes" keeps its mark in
the browser's local storage.

Like the rest of the admin port it has no authentication, and its fault
and delete controls act on the collector at once. Keep the port on
loopback, which is the default.

## Query API

All on port 4319, all `GET`, all JSON. A parameter an endpoint does not
take is a 400, so a misspelled filter cannot match everything.

| Endpoint | Returns |
| --- | --- |
| `/api/overview` | Per service counts, then the most recent error logs and error traces |
| `/api/logs` | Log records |
| `/api/logs/patterns` | Logs grouped by message pattern, most frequent first |
| `/api/spans` | Spans |
| `/api/traces` | One summary per trace, newest first: root, services, span count, duration, status |
| `/api/traces/{trace_id}` | The summary of one trace, its spans as a tree and as a flat list, and its logs |
| `/api/operations` | Per service, span name and kind: count, errors, error rate and duration quantiles |
| `/api/spans/slow` | Spans that took several times the median of their operation |
| `/api/diff` | What is new since a sequence number |
| `/api/exceptions` | Exceptions grouped by service, type and message |
| `/api/attributes` | Attribute keys of one signal with their common values |
| `/api/graph` | Which service calls which, with call and error counts |
| `/api/metrics` | Metric names per service, with kind, unit and series count |
| `/api/metrics/values` | The latest value of every series, flat |
| `/api/series` | Series of a metric: latest point and recent points |
| `/api/services` | Last-seen time and record counts per `service.name` |
| `/api/stats` | Counters per signal and per sender address, stored counts, fault mode |
| `/healthz` | 200 when the process is up |
| `/readyz` | 200 when both OTLP ports accept connections, else 503 saying which does not |

Filters, where they apply:

| Parameter | Meaning |
| --- | --- |
| `service` | `service.name` equals |
| `since`, `until` | RFC 3339 time, or a duration such as `5m` meaning that long ago |
| `attr=key=value` | Record attribute equals. Repeatable, and takes the operators below |
| `resource=key=value` | Resource attribute, the same way |
| `limit` | Most recent N, or with `after_seq` the first N after it. Default 100 |
| `after_seq` | Only records stored after this sequence number |
| `severity` | Logs: at least this level, as a name (`warn`) or number |
| `q` | Logs: body contains, case insensitive |
| `regex` | Logs: body matches this regular expression |
| `trace_id`, `span_id` | Logs and spans |
| `name` | Span name or metric name equals |
| `kind`, `status` | Spans: `server`, `client`, ...; `unset`, `ok`, `error` |
| `min_duration`, `max_duration` | Spans and traces: a duration such as `250ms` |
| `sort` | Traces: `start` (default, newest first) or `duration` (slowest first). Operations: `name` (default), `count`, `errors` or `duration` (by p95), largest first |
| `quantile` | Series: comma separated, default `0.5,0.95,0.99` |
| `points` | Series: recent points per series. Default 100, 0 for latest only |
| `within` | Services: adds `active`, true if seen within this duration |
| `format` | Logs, one trace and metric values: `text` for plain lines; `json` is the default |

`attr` and `resource` conditions:

| Form | Matches when the attribute |
| --- | --- |
| `key=value` | equals the value |
| `key!=value` | differs from the value, or is absent |
| `key^=prefix` | starts with the prefix |
| `key~=regex` | matches the regular expression |
| `key` | is present |
| `!key` | is absent |

Values are compared as text. Regular expressions use the syntax of the
Rust `regex` crate and match anywhere unless anchored; `(?i)` makes one
case insensitive. Encode `=`, `^`, `&` and `+` in a URL, or let curl do it:

    curl -G localhost:4319/api/logs --data-urlencode 'attr=db^=orders'

`/api/logs` and `/api/spans` return `last_seq`, and `/api/stats` returns
the newest sequence number overall. Pass either back as `after_seq` to see
only what arrived since, without a reset. `/api/wait` takes it too. With
`after_seq` a page starts right after the cursor, so repeating the call
with each `last_seq` reads everything in order; `total` larger than
`returned` means there is more. An empty page returns the cursor it was
given.

`/api/overview` is meant as the first call: for each service it gives
log, span, trace and metric counts with how many are errors (a trace
counts as an error for every service in it when any of its spans is), then the
newest error logs and error traces (`limit` of each, default 5), the
rejected request and record counts, and the fault mode. It takes
`service`, `since` and `until`.

`/api/overview`, `/api/diff` and `/api/exceptions` take `format=text`
too, and return the same content as short lines.

With `format=text`, `/api/logs` returns one line per record (time,
severity, service, body, then attributes as `key=value`) and
`/api/traces/{trace_id}` returns the tree as indented lines followed by
the logs of the trace:

    trace 4bf9...4736 error 212.4ms spans=4 errors=1
           0.0ms GET /orders [web] 212.4ms self=8.1ms
           3.2ms   GET /api/orders [api] 201.0ms self=12.5ms
          15.7ms     SELECT orders [api] 188.5ms self=188.5ms ERROR

Each span line has the offset from the start of the trace, the span
name, its service, its duration and its self time.

`/api/logs/patterns` takes the log filters and groups what matches by
message, with the parts that vary masked: numbers become `<n>`, UUIDs
`<uuid>` and other hex ids `<hex>`. A record that carries its message
template in an `{OriginalFormat}` attribute, as .NET logs do, is grouped
by that. Each group has its `count`, highest `severity`, `services`,
`first` and `last` time, and the latest record as `example`.

`/api/traces` lists a trace when any of its spans matches the filters.
`status`, `min_duration` and `max_duration` there apply to the whole
trace, which is `error` if any span is. The slowest traces of a service:

    curl 'localhost:4319/api/traces?service=api&sort=duration&limit=5'

A series is one metric name from one resource and scope with one
attribute set, so two instances of a service that differ in a resource
attribute such as `service.instance.id` are separate series.

`/api/traces/{trace_id}` returns `tree`, the spans nested under their
parents with siblings in start order, `spans`, the full records in
start order, and `logs`, the log records that carry the trace id. A tree node has `offset_ms` from the start of the trace,
`duration_ms`, and `self_ms`, the part of its duration no child covers.
A span whose parent is not stored is a root marked `orphan`. Nesting
stops at 50 levels: a span below that starts a new top level entry with
the id of its parent in `continues`.

`/api/diff?after_seq=N` compares the records stored after `N` with those
up to it, for answering what a change did. Take `last_seq` from
`/api/stats` or `/api/overview` before the change and pass it afterwards.
It returns the `records` counted since, then what was not there before:
`new_log_patterns` (errors first), `new_failing_operations` with a trace
id each, `new_metrics`, `new_services`, and `quiet_services`, which sent
before and have not since. Each list is `{"total", "items"}`, with
`items` cut to `limit` (default 20). It takes `service`, and returns
the `last_seq` it compared up to, for the next comparison.

`/api/spans/slow` takes the span filters and returns the spans that took
at least `factor` times (default 3) the median duration of their
operation, which is the spans sharing their service, name and kind. Each
has its `duration_ms`, the `typical_ms` it is compared with, the `ratio`
and a trace id, highest ratio first. An operation with fewer than 5
spans is left out.

`/api/exceptions` collects `exception` span events and log records with
an `exception.type` attribute, and groups them by service, type and
message with the varying parts masked. Each group has its `count`,
`first` and `last` time, and the latest occurrence as `example`: the
message, a trace id, the span it happened in, and the first 12 lines of
the stack trace. It takes `service`, `since`, `until` and `limit`; the
time range is about when the exception happened, not when its span
began.

`/api/attributes?signal=logs` (or `traces`, `metrics`) answers which
attributes there are to filter on. It takes the filters of that signal
and returns, for record attributes and for resource attributes, each
key with the number of records carrying it, how many `distinct` values
it has, and its most common `values` (`limit` of them, default 5).
Distinct values are tracked up to 1000 per key.

`/api/metrics/values` takes the metric filters and returns one entry per
series with its latest `value`, or `count`, `sum` and `quantiles` for a
histogram, and `per_second` where the series has a rate. Series that
have a `service.instance.id` carry it as `instance`, and a named
instrumentation scope as `scope`. As text it is one line per series,
with `instance=` and `scope=` after the attributes where there are any:

    api http.server.duration{route=/orders} scope=http count=120 sum=5400 p50=40 p95=110 p99=180 ms (2.000/s)

`/api/graph` takes `since` and `until`. An edge is drawn where a span's
parent belongs to another service, with the number of `calls`, how many
were `errors`, and the duration of the called side. A client or producer
span that no stored span answers gives an edge to what its `peer.service`,
`db.system.name`, `db.system`, `messaging.system`, `server.address` or
`net.peer.name` attribute names. The target is marked `external` unless
it is itself a service that sent spans; that is how a database shows up.

`/api/operations` takes the span filters and groups what matches. Its
`duration_ms` quantiles are exact, taken from the stored spans and not
estimated from buckets.

Histogram and exponential histogram points carry `count`, `sum` and a
`quantiles` object estimated by linear interpolation inside the bucket.
Cumulative series report `resets`, the number of times the start time
moved forward among the stored points.

Monotonic sums and histograms report `rate`: `increase` over the points
selected, the `window_s` they span, and `per_second`. For a histogram it
is the rate of observations. A restart of a cumulative series counts
from zero again and does not show as a drop. Bound the window with
`since`, for example `since=1m` for the rate over the last minute. It is
null for gauges, summaries and non-monotonic sums, and for a cumulative
series with one point.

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
`timeout` (default 10s, at most 1h). `signal` is `logs`, `traces` (counts spans) or
`metrics` (counts data points), and the filters are those of the matching
query endpoint. `curl -f` turns the 408 into a non-zero exit.

Both answers carry `matched`, `count` and `wanted`, and the matching
records in `items` with `total`, `returned` and `last_seq`, paged by
`limit` and `after_seq` as the query endpoint would. A wait for metrics
returns data points with their metric name, kind and attributes.

### Expect

    GET /api/expect?signal=logs&service=api&severity=error&max=0

One assertion per call: 200 when it holds, 417 when it does not, so
`curl -f` fails a script. `signal` and the filters are as for wait.

| Parameter | Holds when |
| --- | --- |
| `min`, `max` | the number of matching records is within the bounds |
| `value_min`, `value_max` | metrics: the latest value of every matching series is within the bounds |

With no bound given it expects at least one match. The answer has
`pass`, `count`, the `failures` in words, and up to `limit` (default 5)
of the matching records in `items`, which for `max=0` are the ones that
should not be there. Value bounds apply to sums and gauges; a histogram
has no single value and fails them. A bound must be a finite number,
and integer values are compared exactly, however large.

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
to normal, for example to test that a sender retries.

Add `"signal": "logs"` (or `metrics`, `traces`) to apply a fault to that
signal only. Add `"per_signal": true` with `times` to count for each
signal on its own: `{"mode":"status","status":503,"times":1,
"per_signal":true}` refuses the first request of every signal, in
whatever order they arrive. `GET /api/fault` shows what is `remaining`.

Add `"service": "api"` to apply a fault to requests that carry records
of that `service.name`, and leave other senders alone. The request body
is read to find out, so `hang` and `close` then act after the body has
arrived. A body over the size limit is not looked into and is refused
as usual, and a resource with no records, or with metrics that have no
data points, does not count as a sender.

None of the four applies to `refuse`, which closes the port.

Over gRPC, `status` becomes RESOURCE_EXHAUSTED for 429 and UNAVAILABLE
otherwise, with a `RetryInfo` detail when `retry_after_s` is set.

Setting or clearing a fault drops every open OTLP connection, so the new
mode applies to senders that hold a keep-alive connection. A request in
flight at that moment fails.

## Limits of the counters

`compressed_requests` counts requests that arrived gzip compressed, which
shows whether a sender's compression setting took effect.

A gRPC request refused for being undecodable or over a size limit is
counted as a rejected request with 0 bytes,
because the body size is not available at that point.
