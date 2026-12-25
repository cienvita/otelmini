# otelmini

OTLP collector for development and tests. README.md is the quick start;
docs/reference.md describes ingest, the query API and the test hooks.
Keep both in step with the code.

## Build and test

    cargo build
    cargo test
    cargo clippy --all-targets
    cargo fmt

Integration tests in `tests/collector.rs` start the collector on port 0
and talk to it over HTTP and gRPC. They need no network beyond loopback.

`python sdk-checks/run.py` runs real SDK senders (.NET, Go, Rust) against
a local build. Run it after changing ingest or conversion, and update the
results table in `sdk-checks/README.md` when SDK versions change.

## Layout

* `convert.rs` turns OTLP messages into `model.rs` types. `ingest.rs`
  stores them and is shared by `otlp_http.rs` and `otlp_grpc.rs`.
* `serve.rs` is the accept loop for both OTLP ports. It exists so the
  `refuse` fault can close the socket and so a fault change can drop open
  connections. The admin port uses plain `axum::serve`.
* `jsonl.rs` is the optional file copy. `store.rs` writes to it under
  its own lock so lines stay in sequence order.
* `fault.rs` holds the request level faults as one middleware for both
  listeners.
* `ui.html` is the page served at `/` on the admin port: one file with
  its CSS and JavaScript inline, compiled in with `include_str!`. It
  only calls the API, and puts data in through text nodes, never HTML.
* `api.rs` and `hooks.rs` are the admin port; `query.rs` has the filters
  and aggregations they use.

## Notes

* OTLP types come from the `opentelemetry-proto` crate, so there is no
  protoc step. `status.rs` hand-writes the few `google.rpc` messages.
* Every query endpoint lists its allowed parameters; an unknown one is a
  400. Add new parameters to `Params::parse` and to the endpoint's list.
* On Windows a running `otelmini.exe` locks the binary and makes
  `cargo build` fail with "Access is denied". Stop it first.
* ASCII only in code, comments and docs.
