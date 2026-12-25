#!/usr/bin/env python3
"""Runs each SDK check against a local otelmini and asserts on what arrived.

Builds otelmini and the three senders, starts otelmini on spare ports, runs
every sender over gRPC and over HTTP, and checks the result through the
query API. It then refuses the first requests of each sender with a 503
and checks whether the exporter sends them again. Exits non-zero if any
check fails. A language whose toolchain is not installed is reported as
skipped.

    python sdk-checks/run.py [--only dotnet,go,rust]
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
EXE = ".exe" if os.name == "nt" else ""
GRPC, HTTP, API = 14317, 14318, 14319

# Whether the sender is configured to gzip its requests. The .NET exporter
# has no compression option.
SDKS = {"dotnet": False, "go": True, "rust": True}

# Runs of the retry check: label, sdk, extra environment, and whether the
# exporter is expected to send a refused request again. The .NET exporter
# only retries when the variable below is set.
DOTNET_RETRY = {"OTEL_DOTNET_EXPERIMENTAL_OTLP_RETRY": "in_memory"}
RETRY_RUNS = [
    ("dotnet", "dotnet", {}, False),
    ("dotnet, retry enabled", "dotnet", DOTNET_RETRY, True),
    ("go", "go", {}, True),
    ("rust", "rust", {}, True),
]


def run(cmd, cwd, env=None):
    proc = subprocess.run(
        cmd, cwd=cwd, capture_output=True, text=True, env=dict(os.environ, **(env or {}))
    )
    if proc.returncode != 0:
        raise RuntimeError(
            "%s failed (%d):\n%s%s" % (" ".join(cmd), proc.returncode, proc.stdout, proc.stderr)
        )


def build(sdk, out):
    """Builds one sender and returns the command that runs it."""
    src = os.path.join(HERE, sdk)
    if sdk == "dotnet":
        run(["dotnet", "build", "-c", "Release", "-o", os.path.join(out, "dotnet")], src)
        return ["dotnet", os.path.join(out, "dotnet", "sdk-check.dll")]
    if sdk == "go":
        exe = os.path.join(out, "sdk-check-go" + EXE)
        run(["go", "build", "-o", exe, "."], src)
        return [exe]
    run(["cargo", "build", "--quiet"], src)
    return [os.path.join(src, "target", "debug", "sdk-check" + EXE)]


def api(path, **params):
    url = "http://127.0.0.1:%d%s" % (API, path)
    if params:
        url += "?" + urllib.parse.urlencode(params)
    with urllib.request.urlopen(url, timeout=30) as resp:
        return json.load(resp)


def wait(signal, service, count):
    try:
        api("/api/wait", signal=signal, service=service, count=count, timeout="15s")
    except urllib.error.HTTPError as e:
        if e.code != 408:
            raise
        # The checks below say what is missing.


def call(method, path, body=None):
    req = urllib.request.Request(
        "http://127.0.0.1:%d%s" % (API, path),
        data=None if body is None else json.dumps(body).encode(),
        method=method,
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.load(resp)


def retry_run(cmd, sdk, transport, port, env):
    """Runs one sender with the first request of each signal answered 503.

    Returns, per signal, whether everything still arrived, which it only
    does if the exporter sent the refused request again.
    """
    service = "%s-%s" % (sdk, transport)
    call("POST", "/api/reset")
    call("PUT", "/api/fault", {
        "mode": "status", "status": 503, "retry_after_s": 1, "times": 1, "per_signal": True,
    })
    run(cmd + [transport, "127.0.0.1:%d" % port], HERE, env)
    used = 3 - sum(call("GET", "/api/fault")["remaining"].values())
    fails = check(service)
    call("DELETE", "/api/fault")
    return {signal: not fails[signal] for signal in fails}, used


def compressed():
    signals = api("/api/stats")["signals"]
    return sum(s["total"]["compressed_requests"] for s in signals.values())


def check(service):
    """Returns the failed expectations for one service, grouped by signal."""
    fails = {"logs": [], "traces": [], "metrics": []}

    def expect(signal, what, ok):
        if not ok:
            fails[signal].append(what)

    spans = api("/api/spans", service=service)["items"]
    traces = api("/api/traces", service=service)["items"]
    expect("traces", "one trace", len(traces) == 1)
    expect("traces", "two spans", len(spans) == 2)
    root = next((s for s in spans if s["name"] == "GET /orders"), None)
    child = next((s for s in spans if s["name"] == "SELECT orders"), None)
    trace_id = None
    if traces:
        expect("traces", "trace status error", traces[0]["status"] == "error")
        expect("traces", "trace root name", traces[0]["root_name"] == "GET /orders")
    if root and child:
        trace_id = root["trace_id"]
        expect("traces", "root kind server", root["kind"] == "server")
        expect("traces", "root has no parent", root["parent_span_id"] is None)
        expect("traces", "child kind client", child["kind"] == "client")
        expect("traces", "child parent is root", child["parent_span_id"] == root["span_id"])
        expect("traces", "child status error", child["status"] == "error")
        expect("traces", "child status message", child["status_message"] == "connection reset")
        expect("traces", "child exception event", [e["name"] for e in child["events"]] == ["exception"])
        expect("traces", "service.version", root["resource"].get("service.version") == "1.2.3")
        expect("traces", "scope name", root["scope"]["name"] == "check")
    else:
        expect("traces", "root and child spans by name", False)

    logs = api("/api/logs", service=service)["items"]
    errors = api("/api/logs", service=service, severity="error")["items"]
    expect("logs", "two records", len(logs) == 2)
    expect("logs", "one at error", len(errors) == 1)
    if errors:
        expect("logs", "error body", errors[0]["body"] == "db failed for orders")
    expect("logs", "body search", api("/api/logs", service=service, q="handling")["total"] == 1)
    expect("logs", "trace id on records", bool(logs) and all(l["trace_id"] == trace_id for l in logs))

    kinds = {m["name"]: m for m in api("/api/metrics", service=service)["items"]}
    wanted = {
        "requests": "sum",
        "queue_depth": "gauge",
        "latency": "histogram",
        "payload": "exponential_histogram",
    }
    for name, kind in wanted.items():
        expect("metrics", "%s is %s" % (name, kind), kinds.get(name, {}).get("kind") == kind)

    def latest(name):
        items = api("/api/series", service=service, name=name, points=0)["items"]
        return items[0] if items else None

    requests = latest("requests")
    if requests:
        expect("metrics", "requests value", requests["latest"]["value"] == 3)
        expect("metrics", "requests monotonic", requests["monotonic"] is True)
        expect("metrics", "requests attribute", requests["attributes"].get("route") == "/orders")
    gauge = latest("queue_depth")
    if gauge:
        expect("metrics", "queue_depth value", gauge["latest"]["value"] == 7)
    latency = latest("latency")
    if latency:
        point = latency["latest"]
        expect("metrics", "latency count and sum", (point["count"], point["sum"]) == (4, 307))
        expect("metrics", "latency unit", latency["unit"] == "ms")
        expect("metrics", "latency p50 in range", 5 <= point["quantiles"]["0.5"] <= 250)
    payload = latest("payload")
    if payload:
        point = payload["latest"]
        expect("metrics", "payload count and sum", (point["count"], point["sum"]) == (4, 30700))
        expect("metrics", "payload p50 in range", 500 <= point["quantiles"]["0.5"] <= 25000)
    return fails


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--only", default=",".join(SDKS), help="comma separated: dotnet,go,rust")
    parser.add_argument(
        "--require-all",
        action="store_true",
        help="fail when a toolchain is missing, where the default is to skip it",
    )
    args = parser.parse_args()
    chosen = [s for s in args.only.split(",") if s]
    unknown = [s for s in chosen if s not in SDKS]
    if unknown:
        parser.error("unknown sdk: %s" % ", ".join(unknown))

    run(["cargo", "build", "--quiet"], ROOT)
    out = tempfile.mkdtemp(prefix="otelmini-sdk-checks-")
    rows, retry_rows, failed = [], [], False
    commands = {}
    collector = subprocess.Popen(
        [
            os.path.join(ROOT, "target", "debug", "otelmini" + EXE),
            "--grpc-port", str(GRPC),
            "--http-port", str(HTTP),
            "--api-port", str(API),
        ],
        stderr=subprocess.DEVNULL,
    )
    try:
        for _ in range(50):
            try:
                api("/readyz")
                break
            except OSError:
                time.sleep(0.1)
        else:
            raise RuntimeError("otelmini did not start on port %d" % API)

        for sdk in chosen:
            tool = "cargo" if sdk == "rust" else sdk
            if shutil.which(tool) is None:
                failed = failed or args.require_all
                word = "FAIL" if args.require_all else "skipped"
                rows.append((sdk, "-", "-", "-", "-", "-", "%s: %s not found" % (word, tool)))
                continue
            cmd = build(sdk, out)
            commands[sdk] = cmd
            for transport, port in (("grpc", GRPC), ("http", HTTP)):
                service = "%s-%s" % (sdk, transport)
                before = compressed()
                run(cmd + [transport, "127.0.0.1:%d" % port], HERE)
                wait("logs", service, 2)
                wait("traces", service, 2)
                wait("metrics", service, 4)
                fails = check(service)
                gzip = compressed() > before
                if gzip != SDKS[sdk]:
                    fails["metrics"].append("gzip expected %s" % SDKS[sdk])
                notes = [w for group in fails.values() for w in group]
                failed = failed or bool(notes)
                cell = lambda signal: "FAIL" if fails[signal] else "ok"
                rows.append((
                    sdk, transport, cell("logs"), cell("traces"), cell("metrics"),
                    "yes" if gzip else "no", "; ".join(notes) or "pass",
                ))

        rejected = api("/api/stats")["signals"]
        refused = sum(
            s["total"]["rejected_requests"] + s["total"]["records_rejected"]
            for s in rejected.values()
        )
        if refused:
            failed = True

        # Last, because it resets the collector between runs.
        for label, sdk, env, expected in RETRY_RUNS:
            if sdk not in commands:
                continue
            for transport, port in (("grpc", GRPC), ("http", HTTP)):
                arrived, used = retry_run(commands[sdk], sdk, transport, port, env)
                word = lambda signal: "yes" if arrived[signal] else "no"
                # A refusal that never reached the sender proves nothing.
                ok = used == 3 and all(v == expected for v in arrived.values())
                failed = failed or not ok
                retry_rows.append((
                    label, transport, word("logs"), word("traces"), word("metrics"),
                    "as expected" if ok else "FAIL, expected %s" % ("yes" if expected else "no"),
                ))
    finally:
        collector.terminate()
        collector.wait(timeout=10)
        shutil.rmtree(out, ignore_errors=True)

    header = ("sdk", "transport", "logs", "traces", "metrics", "gzip", "result")
    print("| " + " | ".join(header) + " |")
    print("|" + " --- |" * len(header))
    for row in rows:
        print("| " + " | ".join(row) + " |")
    print()
    print("requests or records rejected by otelmini: %d" % refused)
    if retry_rows:
        print()
        print("Resent after a 503 with Retry-After (first request of each signal refused):")
        print()
        header = ("sdk", "transport", "logs", "traces", "metrics", "result")
        print("| " + " | ".join(header) + " |")
        print("|" + " --- |" * len(header))
        for row in retry_rows:
            print("| " + " | ".join(row) + " |")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
