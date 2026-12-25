# Changelog

## 0.3.0 - 2026-12-25

Added

* A page for people at `/` on the admin port: overview, logs, traces
  with a waterfall, operations, metrics with a chart over time,
  exceptions, changes since a mark, and fault controls.

Fixed

* `/api/expect` compares a large integer value exactly against a bound
  written as a float.
* Log patterns keep a UUID whole when a number and a dot come before it.
* A redirect fault with an empty `location` is refused.

## 0.2.1 - 2026-12-25

Fixed

* `/api/overview` returns a `last_seq` that covers exactly what it
  summarises, so it is safe as a cursor for `/api/diff`.
* A service fault no longer applies to an HTTP body a few bytes over
  the size limit, or to metrics that have no data points.

## 0.2.0 - 2026-12-25

Added

* `/api/overview`: counts per service and the most recent errors.
* `/api/traces/{trace_id}` returns the spans as a tree with self time.
* `/api/wait` returns the records it waited for.
* `attr` and `resource` filters take `!=`, `^=`, `~=`, `key` and `!key`;
  logs take `regex`.
* `/api/series` reports a rate for monotonic sums and histograms.
* Every option reads an `OTELMINI_*` environment variable.
* Faults take `signal` and `per_signal`.
* `since` and `until` accept a UTC offset.
* The SDK checks cover retry after a 503.
* `/api/traces/{trace_id}` includes the logs of the trace.
* `min_duration` and `max_duration` for spans and traces, and
  `sort=duration` for traces.
* `/api/operations`: span statistics per service and span name.
* `/api/logs/patterns`: logs grouped by message pattern.
* `/api/graph`: which service calls which.
* `format=text` for logs, one trace, metric values, overview, diff and
  exceptions.
* `/api/metrics/values`: the latest value of every series.
* `/api/diff`: what is new since a sequence number.
* `/api/expect`: one assertion per call, 417 when it fails.
* `/api/exceptions`: exceptions grouped by type and message.
* `/api/attributes`: attribute keys with their common values.
* Faults can be limited to one service with `service`.
* `/api/spans/slow`: spans far above the median of their operation.

Changed

* Ctrl-C and SIGTERM let requests in flight finish, for up to five
  seconds.
* `/readyz` answers 503 while an OTLP port is not accepting.
* A gzip gRPC message over `--max-body-bytes` is refused.
* The container image is configured through `OTELMINI_BIND` and stops
  on SIGTERM.

Fixed

* A slow query no longer holds up ingest.

## 0.1.1 - 2026-12-24

Fixed

* Metric series were merged across resources and scopes.
* `after_seq` with `limit` skipped records.
* `--max-body-bytes` was not applied to uncompressed gRPC messages.
* Extreme histogram values from a sender could overflow.
* The `status` fault answered JSON senders in protobuf.
* The listener could stay closed after a `refuse` fault.

## 0.1.0 - 2026-12-24

First release.
