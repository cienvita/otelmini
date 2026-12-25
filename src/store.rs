//! In-memory storage: one ring buffer per signal, bounded by record count
//! and optionally by age, plus the ingest counters.

use crate::jsonl::{Jsonl, Stream};
use crate::model::{LogEntry, MetricPoint, SpanEntry, now_ns, time_json};
use serde::Serialize;
use serde_json::{Map, Value as Json, json};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::sync::watch;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Signal {
    Logs,
    Metrics,
    Traces,
}

impl Signal {
    pub const ALL: [Signal; 3] = [Signal::Logs, Signal::Metrics, Signal::Traces];

    /// The signal an export request is for, from its OTLP/HTTP path
    /// (`/v1/logs`) or its gRPC method path.
    pub fn from_path(path: &str) -> Option<Signal> {
        if path == "/v1/logs" || path.contains(".logs.") {
            Some(Signal::Logs)
        } else if path == "/v1/metrics" || path.contains(".metrics.") {
            Some(Signal::Metrics)
        } else if path == "/v1/traces" || path.contains(".trace.") {
            Some(Signal::Traces)
        } else {
            None
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Signal::Logs => "logs",
            Signal::Metrics => "metrics",
            Signal::Traces => "traces",
        }
    }
}

#[derive(Debug, Default, Clone, Serialize)]
pub struct Counters {
    pub requests: u64,
    pub rejected_requests: u64,
    pub decode_errors: u64,
    /// Requests that arrived gzip compressed.
    pub compressed_requests: u64,
    pub records_accepted: u64,
    pub records_rejected: u64,
    pub bytes: u64,
}

impl Counters {
    fn add(&mut self, o: &Counters) {
        self.requests += o.requests;
        self.rejected_requests += o.rejected_requests;
        self.decode_errors += o.decode_errors;
        self.compressed_requests += o.compressed_requests;
        self.records_accepted += o.records_accepted;
        self.records_rejected += o.records_rejected;
        self.bytes += o.bytes;
    }
}

#[derive(Debug, Default, Clone)]
struct ServiceSeen {
    last_seen_ns: u64,
    logs: u64,
    points: u64,
    spans: u64,
}

#[derive(Default)]
struct Inner {
    seq: u64,
    logs: VecDeque<Arc<LogEntry>>,
    points: VecDeque<Arc<MetricPoint>>,
    spans: VecDeque<Arc<SpanEntry>>,
    stats: BTreeMap<(Signal, String), Counters>,
    services: BTreeMap<String, ServiceSeen>,
}

pub struct Store {
    inner: Mutex<Inner>,
    max_records: usize,
    max_age: Option<Duration>,
    version: watch::Sender<u64>,
    started: Instant,
    jsonl: Option<Jsonl>,
}

fn prune<T>(q: &mut VecDeque<Arc<T>>, received: impl Fn(&T) -> u64, cutoff: u64) {
    while q.front().is_some_and(|r| received(r) < cutoff) {
        q.pop_front();
    }
}

impl Store {
    pub fn new(max_records: usize, max_age: Option<Duration>, jsonl: Option<Jsonl>) -> Self {
        Store {
            inner: Mutex::new(Inner::default()),
            max_records: max_records.max(1),
            max_age,
            version: watch::channel(0).0,
            started: Instant::now(),
            jsonl,
        }
    }

    /// Locks the store and drops whatever has aged out.
    fn lock(&self) -> MutexGuard<'_, Inner> {
        // A panic while holding the lock leaves plain data behind, which is
        // still usable.
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(age) = self.max_age {
            let cutoff = now_ns().saturating_sub(age.as_nanos() as u64);
            prune(&mut g.logs, |r| r.received_ns, cutoff);
            prune(&mut g.points, |r| r.received_ns, cutoff);
            prune(&mut g.spans, |r| r.received_ns, cutoff);
        }
        g
    }

    fn changed(&self) {
        self.version.send_modify(|v| *v += 1);
    }

    /// Fires after every insert and reset.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.version.subscribe()
    }

    pub fn add_logs(&self, records: Vec<LogEntry>) {
        if records.is_empty() {
            return;
        }
        let mut g = self.lock();
        let mut lines = String::new();
        for mut r in records {
            g.seq += 1;
            r.seq = g.seq;
            if self.jsonl.is_some() {
                lines.push_str(&r.to_json().to_string());
                lines.push('\n');
            }
            let s = g.services.entry(r.resource.service.clone()).or_default();
            s.last_seen_ns = r.received_ns;
            s.logs += 1;
            if g.logs.len() >= self.max_records {
                g.logs.pop_front();
            }
            g.logs.push_back(Arc::new(r));
        }
        // Written under the lock so lines are in sequence order.
        if let Some(j) = &self.jsonl {
            j.append(Stream::Logs, &lines);
        }
        drop(g);
        self.changed();
    }

    pub fn add_points(&self, records: Vec<MetricPoint>) {
        if records.is_empty() {
            return;
        }
        let mut g = self.lock();
        let mut lines = String::new();
        for mut r in records {
            g.seq += 1;
            r.seq = g.seq;
            if self.jsonl.is_some() {
                lines.push_str(&r.to_flat_json().to_string());
                lines.push('\n');
            }
            let s = g.services.entry(r.resource.service.clone()).or_default();
            s.last_seen_ns = r.received_ns;
            s.points += 1;
            if g.points.len() >= self.max_records {
                g.points.pop_front();
            }
            g.points.push_back(Arc::new(r));
        }
        // Written under the lock so lines are in sequence order.
        if let Some(j) = &self.jsonl {
            j.append(Stream::Metrics, &lines);
        }
        drop(g);
        self.changed();
    }

    pub fn add_spans(&self, records: Vec<SpanEntry>) {
        if records.is_empty() {
            return;
        }
        let mut g = self.lock();
        let mut lines = String::new();
        for mut r in records {
            g.seq += 1;
            r.seq = g.seq;
            if self.jsonl.is_some() {
                lines.push_str(&r.to_json().to_string());
                lines.push('\n');
            }
            let s = g.services.entry(r.resource.service.clone()).or_default();
            s.last_seen_ns = r.received_ns;
            s.spans += 1;
            if g.spans.len() >= self.max_records {
                g.spans.pop_front();
            }
            g.spans.push_back(Arc::new(r));
        }
        // Written under the lock so lines are in sequence order.
        if let Some(j) = &self.jsonl {
            j.append(Stream::Spans, &lines);
        }
        drop(g);
        self.changed();
    }

    /// Counts a request that was decoded and ingested.
    pub fn record_request(
        &self,
        signal: Signal,
        sender: &str,
        bytes: usize,
        accepted: usize,
        rejected: i64,
    ) {
        let mut g = self.lock();
        let c = g.stats.entry((signal, sender.to_owned())).or_default();
        c.requests += 1;
        c.bytes += bytes as u64;
        c.records_accepted += accepted as u64;
        c.records_rejected += rejected.max(0) as u64;
    }

    /// Counts a request that arrived gzip compressed, on top of whichever
    /// of the two calls below counts the request itself.
    pub fn record_compressed(&self, signal: Signal, sender: &str) {
        let mut g = self.lock();
        g.stats
            .entry((signal, sender.to_owned()))
            .or_default()
            .compressed_requests += 1;
    }

    /// Adds a line to `rejected.jsonl`, stamped with the current time.
    pub fn log_rejection(&self, mut entry: Json) {
        if let Some(j) = &self.jsonl {
            let mut line = json!({ "time": time_json(now_ns()) });
            if let (Some(line), Some(entry)) = (line.as_object_mut(), entry.as_object_mut()) {
                line.append(entry);
            }
            j.append_value(Stream::Rejected, &line);
        }
    }

    /// Counts a request that was refused as a whole.
    pub fn record_rejected_request(
        &self,
        signal: Signal,
        sender: &str,
        bytes: usize,
        decode_error: bool,
    ) {
        let mut g = self.lock();
        let c = g.stats.entry((signal, sender.to_owned())).or_default();
        c.requests += 1;
        c.rejected_requests += 1;
        c.bytes += bytes as u64;
        if decode_error {
            c.decode_errors += 1;
        }
    }

    // The readers below copy the record pointers under the lock and
    // filter after releasing it, so a slow filter such as a regular
    // expression over every log body does not hold up ingest.

    /// Everything stored and the sequence number it goes up to, taken
    /// together so a cursor made from one covers exactly the other.
    #[allow(clippy::type_complexity)]
    pub fn snapshot(
        &self,
    ) -> (
        Vec<Arc<LogEntry>>,
        Vec<Arc<SpanEntry>>,
        Vec<Arc<MetricPoint>>,
        u64,
    ) {
        let g = self.lock();
        (
            g.logs.iter().cloned().collect(),
            g.spans.iter().cloned().collect(),
            g.points.iter().cloned().collect(),
            g.seq,
        )
    }

    fn all_logs(&self) -> Vec<Arc<LogEntry>> {
        self.lock().logs.iter().cloned().collect()
    }

    fn all_points(&self) -> Vec<Arc<MetricPoint>> {
        self.lock().points.iter().cloned().collect()
    }

    fn all_spans(&self) -> Vec<Arc<SpanEntry>> {
        self.lock().spans.iter().cloned().collect()
    }

    pub fn logs(&self, keep: impl Fn(&LogEntry) -> bool) -> Vec<Arc<LogEntry>> {
        let mut all = self.all_logs();
        all.retain(|r| keep(r));
        all
    }

    pub fn points(&self, keep: impl Fn(&MetricPoint) -> bool) -> Vec<Arc<MetricPoint>> {
        let mut all = self.all_points();
        all.retain(|r| keep(r));
        all
    }

    pub fn spans(&self, keep: impl Fn(&SpanEntry) -> bool) -> Vec<Arc<SpanEntry>> {
        let mut all = self.all_spans();
        all.retain(|r| keep(r));
        all
    }

    pub fn count_logs(&self, keep: impl Fn(&LogEntry) -> bool) -> usize {
        self.all_logs().iter().filter(|r| keep(r)).count()
    }

    pub fn count_points(&self, keep: impl Fn(&MetricPoint) -> bool) -> usize {
        self.all_points().iter().filter(|r| keep(r)).count()
    }

    pub fn count_spans(&self, keep: impl Fn(&SpanEntry) -> bool) -> usize {
        self.all_spans().iter().filter(|r| keep(r)).count()
    }

    /// Drops stored records, counters and last-seen times, and empties the
    /// JSON Lines files.
    pub fn reset(&self) {
        let mut g = self.lock();
        let seq = g.seq;
        *g = Inner::default();
        // Sequence numbers keep rising so a reader can tell old from new.
        g.seq = seq;
        if let Some(j) = &self.jsonl {
            j.truncate();
        }
        drop(g);
        self.changed();
    }

    /// Last-seen time and record counts per `service.name`.
    pub fn services(&self, within: Option<Duration>) -> Json {
        let g = self.lock();
        let now = now_ns();
        let list: Vec<Json> = g
            .services
            .iter()
            .map(|(name, s)| {
                let age_ns = now.saturating_sub(s.last_seen_ns);
                let mut m = Map::new();
                m.insert("service".into(), json!(name));
                m.insert("last_seen".into(), time_json(s.last_seen_ns));
                m.insert("age_ms".into(), json!(age_ns / 1_000_000));
                if let Some(w) = within {
                    m.insert("active".into(), json!(age_ns <= w.as_nanos() as u64));
                }
                m.insert("logs".into(), json!(s.logs));
                m.insert("metric_points".into(), json!(s.points));
                m.insert("spans".into(), json!(s.spans));
                Json::Object(m)
            })
            .collect();
        Json::Array(list)
    }

    pub fn stats(&self) -> Json {
        let g = self.lock();
        let mut signals = Map::new();
        for signal in Signal::ALL {
            let mut total = Counters::default();
            let mut senders = Map::new();
            for ((s, sender), c) in &g.stats {
                if *s == signal {
                    total.add(c);
                    senders.insert(sender.clone(), json!(c));
                }
            }
            signals.insert(
                signal.as_str().into(),
                json!({ "total": total, "senders": senders }),
            );
        }
        json!({
            "uptime_s": self.started.elapsed().as_secs(),
            "last_seq": g.seq,
            "stored": {
                "logs": g.logs.len(),
                "metric_points": g.points.len(),
                "spans": g.spans.len(),
            },
            "limits": {
                "max_records_per_signal": self.max_records,
                "max_age_s": self.max_age.map(|d| d.as_secs()),
            },
            "jsonl_dir": self.jsonl.as_ref().map(|j| j.dir().display().to_string()),
            "signals": signals,
        })
    }
}
