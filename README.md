# otelmini

[![stability: experimental](https://img.shields.io/badge/stability-experimental-orange)](https://github.com/cienvita/.github/blob/main/STABILITY.md)
[![CI](https://github.com/cienvita/otelmini/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/cienvita/otelmini/actions/workflows/ci.yml)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![Rust 1.96+](https://img.shields.io/badge/rust-1.96%2B-orange.svg)](Cargo.toml)

> **Experimental.** This project is an experiment. Do not rely on it in
> production or for any other work that matters: it may have serious bugs
> and can change in incompatible ways at any time. See the
> [stability stages](https://github.com/cienvita/.github/blob/main/STABILITY.md).

An OTLP collector for development and test environments. It accepts logs,
metrics and traces over OTLP/HTTP and OTLP/gRPC, keeps them in memory, and
answers questions about them over a JSON API. It has no TLS, no
authentication and no forwarding, so keep it on a development network.

## Install

Archives for Linux, macOS and Windows are on the
[releases page](https://github.com/cienvita/otelmini/releases). Or build
from source:

    cargo install --git https://github.com/cienvita/otelmini

## Run

    otelmini

| Port | Use |
| --- | --- |
| 4317 | OTLP/gRPC, plain text |
| 4318 | OTLP/HTTP: `POST /v1/logs`, `/v1/metrics`, `/v1/traces` |
| 4319 | Query API and test hooks |

It listens on `127.0.0.1`; pass `--bind 0.0.0.0` for senders in containers
or on other hosts. `--help` lists the rest. Each option also reads an
environment variable, `OTELMINI_BIND` for `--bind` and so on.

    OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317   # gRPC
    OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318   # http/protobuf

With Docker, where the image binds `0.0.0.0`:

    docker run --rm -p 4317-4319:4317-4319 ghcr.io/cienvita/otelmini

Add `--jsonl-dir <dir>` to also get `logs.jsonl`, `spans.jsonl`,
`metrics.jsonl` and `rejected.jsonl`, one record per line, for grep and jq.

## Look

Open `http://localhost:4319/` for a page over the same data: an
overview per service, logs, traces as a waterfall, operations, metrics
with a chart over time, exceptions, what changed since a mark, and the
fault controls.
It is one file inside the binary and loads nothing from elsewhere.

## Query

    curl 'localhost:4319/api/overview?since=5m'
    curl 'localhost:4319/api/services?within=1m'
    curl 'localhost:4319/api/logs?service=api&severity=error&since=5m'
    curl 'localhost:4319/api/logs/patterns?severity=warn'
    curl 'localhost:4319/api/exceptions?since=10m&format=text'
    curl 'localhost:4319/api/attributes?signal=logs&service=api'
    curl 'localhost:4319/api/traces?service=api&status=error'
    curl 'localhost:4319/api/traces/<trace_id>?format=text'
    curl 'localhost:4319/api/operations?service=api&sort=duration'
    curl 'localhost:4319/api/spans/slow?service=api'
    curl 'localhost:4319/api/metrics?service=api'
    curl 'localhost:4319/api/metrics/values?service=api&format=text'
    curl 'localhost:4319/api/series?name=http.server.duration&quantile=0.95'
    curl 'localhost:4319/api/stats'
    curl 'localhost:4319/api/diff?after_seq=<last_seq from before a change>'

## Test hooks

    curl -f 'localhost:4319/api/wait?signal=logs&service=api&count=3&timeout=10s'
    curl -f 'localhost:4319/api/expect?signal=logs&severity=error&max=0'
    curl -X POST localhost:4319/api/reset
    curl -X PUT localhost:4319/api/fault -d '{"mode":"status","status":503,"times":2}'
    curl -X DELETE localhost:4319/api/fault

Fault modes are `refuse`, `hang`, `slow`, `close`, `status` and `redirect`.

Every endpoint, filter, fault body and response code is in
[docs/reference.md](docs/reference.md).

## Build and test

    cargo build
    cargo test

`python sdk-checks/run.py` sends from the .NET, Go and Rust OpenTelemetry
SDKs and checks what arrived; see [sdk-checks](sdk-checks/README.md).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.

Assisted by Claude Code (Fable 5.2).
