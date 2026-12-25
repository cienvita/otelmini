# Security

otelmini is a development and test tool. It has no TLS and no
authentication, by design: anyone who can reach its ports can send it
data, read everything it holds through the query API, and change its
behaviour through the test hooks. It listens on `127.0.0.1` unless told
otherwise. Do not expose it to a network you do not trust, and do not
send it production data.

That is the intended behaviour and not a vulnerability. Problems worth
reporting are ones that go beyond it, for example a request that crashes
the process, reads or writes files outside `--jsonl-dir`, or uses
unbounded memory despite the size and record limits.

To report one, use "Report a vulnerability" under the Security tab of
the repository. Fixes go into the latest release only.
