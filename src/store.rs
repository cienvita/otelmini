//! In-memory storage: one ring buffer per signal, bounded by record count
//! and optionally by age, plus the ingest counters.

use crate::model::{LogEntry, MetricPoint, SpanEntry, now_ns, time_json};
use serde::Serialize;
use serde_json::{Map, Value as Json, json};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::sync::watch;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Signal {
    Logs,
    Metrics,
    Traces,
}

impl Signal {
    pub const ALL: [Signal; 3] = [Signal::Logs, Signal::Metrics, Signal::Traces];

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
    pub records_accepted: u64,
    pub records_rejected: u64,
    pub bytes: u64,
}

impl Counters {
    fn add(&mut self, o: &Counters) {
        self.requests += o.requests;
        self.rejected_requests += o.rejected_requests;
        self.decode_errors += o.decode_errors;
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
}

fn prune<T>(q: &mut VecDeque<Arc<T>>, received: impl Fn(&T) -> u64, cutoff: u64) {
    while q.front().is_some_and(|r| received(r) < cutoff) {
        q.pop_front();
    }
}

impl Store {
    pub fn new(max_records: usize, max_age: Option<Duration>) -> Self {
        Store {
            inner: Mutex::new(Inner::default()),
            max_records: max_records.max(1),
            max_age,
            version: watch::channel(0).0,
            started: Instant::now(),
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
        for mut r in records {
            g.seq += 1;
            r.seq = g.seq;
            let s = g.services.entry(r.resource.service.clone()).or_default();
            s.last_seen_ns = r.received_ns;
            s.logs += 1;
            if g.logs.len() >= self.max_records {
                g.logs.pop_front();
            }
            g.logs.push_back(Arc::new(r));
        }
        drop(g);
        self.changed();
    }

    pub fn add_points(&self, records: Vec<MetricPoint>) {
        if records.is_empty() {
            return;
        }
        let mut g = self.lock();
        for mut r in records {
            g.seq += 1;
            r.seq = g.seq;
            let s = g.services.entry(r.resource.service.clone()).or_default();
            s.last_seen_ns = r.received_ns;
            s.points += 1;
            if g.points.len() >= self.max_records {
                g.points.pop_front();
            }
            g.points.push_back(Arc::new(r));
        }
        drop(g);
        self.changed();
    }

    pub fn add_spans(&self, records: Vec<SpanEntry>) {
        if records.is_empty() {
            return;
        }
        let mut g = self.lock();
        for mut r in records {
            g.seq += 1;
            r.seq = g.seq;
            let s = g.services.entry(r.resource.service.clone()).or_default();
            s.last_seen_ns = r.received_ns;
            s.spans += 1;
            if g.spans.len() >= self.max_records {
                g.spans.pop_front();
            }
            g.spans.push_back(Arc::new(r));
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

    pub fn logs(&self, keep: impl Fn(&LogEntry) -> bool) -> Vec<Arc<LogEntry>> {
        self.lock()
            .logs
            .iter()
            .filter(|r| keep(r))
            .cloned()
            .collect()
    }

    pub fn points(&self, keep: impl Fn(&MetricPoint) -> bool) -> Vec<Arc<MetricPoint>> {
        self.lock()
            .points
            .iter()
            .filter(|r| keep(r))
            .cloned()
            .collect()
    }

    pub fn spans(&self, keep: impl Fn(&SpanEntry) -> bool) -> Vec<Arc<SpanEntry>> {
        self.lock()
            .spans
            .iter()
            .filter(|r| keep(r))
            .cloned()
            .collect()
    }

    /// Drops stored records, counters and last-seen times.
    pub fn reset(&self) {
        let mut g = self.lock();
        let seq = g.seq;
        *g = Inner::default();
        // Sequence numbers keep rising so a reader can tell old from new.
        g.seq = seq;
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
            "signals": signals,
        })
    }
}
