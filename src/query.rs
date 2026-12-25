//! Query parameters, record filters and the aggregations the JSON API
//! serves: trace summaries, metric series and histogram quantiles.

use crate::model::*;
use serde_json::{Value as Json, json};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Debug, Default)]
pub struct Params {
    pub service: Option<String>,
    pub since: Option<u64>,
    pub until: Option<u64>,
    pub attrs: Vec<AttrFilter>,
    pub resource: Vec<AttrFilter>,
    pub limit: Option<usize>,
    pub severity: Option<i32>,
    pub q: Option<String>,
    pub regex: Option<regex::Regex>,
    pub trace_id: Option<String>,
    pub span_id: Option<String>,
    pub name: Option<String>,
    pub status: Option<String>,
    pub kind: Option<String>,
    pub quantiles: Vec<f64>,
    pub points: Option<usize>,
    pub signal: Option<String>,
    pub count: Option<usize>,
    pub timeout: Option<Duration>,
    pub within: Option<Duration>,
    pub after_seq: Option<u64>,
    pub min_duration: Option<Duration>,
    pub max_duration: Option<Duration>,
    pub sort: Option<String>,
    /// `format=text` asks for plain lines where an endpoint has them.
    pub text: bool,
    pub min: Option<usize>,
    pub max: Option<usize>,
    pub value_min: Option<Bound>,
    pub value_max: Option<Bound>,
    pub factor: Option<f64>,
}

/// One `attr` or `resource` condition.
#[derive(Debug)]
pub struct AttrFilter {
    key: String,
    op: AttrOp,
}

#[derive(Debug)]
enum AttrOp {
    Exists,
    Absent,
    Eq(String),
    Ne(String),
    Prefix(String),
    Regex(regex::Regex),
}

fn pattern(v: &str) -> Result<regex::Regex, String> {
    regex::Regex::new(v).map_err(|e| format!("bad regular expression '{v}': {e}"))
}

impl AttrFilter {
    /// `key=value`, `key!=value`, `key^=prefix`, `key~=regex`, `key` for
    /// present and `!key` for absent.
    fn parse(v: &str) -> Result<AttrFilter, String> {
        let (key, op) = match v.split_once('=') {
            None => match v.strip_prefix('!') {
                Some(key) => (key, AttrOp::Absent),
                None => (v, AttrOp::Exists),
            },
            Some((left, value)) => {
                if let Some(key) = left.strip_suffix('!') {
                    (key, AttrOp::Ne(value.to_owned()))
                } else if let Some(key) = left.strip_suffix('^') {
                    (key, AttrOp::Prefix(value.to_owned()))
                } else if let Some(key) = left.strip_suffix('~') {
                    (key, AttrOp::Regex(pattern(value)?))
                } else {
                    (left, AttrOp::Eq(value.to_owned()))
                }
            }
        };
        if key.is_empty() {
            return Err(format!("missing attribute key in '{v}'"));
        }
        Ok(AttrFilter {
            key: key.to_owned(),
            op,
        })
    }

    /// A missing attribute fails every comparison except `!=` and `!key`.
    fn matches(&self, set: &Attrs) -> bool {
        let Some(value) = attr_get(set, &self.key) else {
            return matches!(self.op, AttrOp::Absent | AttrOp::Ne(_));
        };
        let text = value.as_text();
        match &self.op {
            AttrOp::Exists => true,
            AttrOp::Absent => false,
            AttrOp::Eq(v) => text == *v,
            AttrOp::Ne(v) => text != *v,
            AttrOp::Prefix(v) => text.starts_with(v.as_str()),
            AttrOp::Regex(r) => r.is_match(&text),
        }
    }
}

fn duration(v: &str) -> Result<Duration, String> {
    humantime::parse_duration(v).map_err(|e| format!("bad duration '{v}': {e}"))
}

/// An RFC 3339 time with `Z` or a numeric offset such as `+01:00`.
fn rfc3339(v: &str) -> Option<SystemTime> {
    if let Ok(t) = humantime::parse_rfc3339_weak(v) {
        return Some(t);
    }
    // humantime reads UTC only: read the local time as if it were UTC,
    // then move it by the offset.
    let at = v.len().checked_sub(6)?;
    let (local, offset) = (v.get(..at)?, v.get(at..)?.as_bytes());
    if offset[3] != b':' {
        return None;
    }
    let digits = |i: usize| -> Option<u64> {
        let (a, b) = (offset[i], offset[i + 1]);
        (a.is_ascii_digit() && b.is_ascii_digit()).then(|| u64::from((a - b'0') * 10 + (b - b'0')))
    };
    let (hours, minutes) = (digits(1)?, digits(4)?);
    if hours > 23 || minutes > 59 {
        return None;
    }
    let shift = Duration::from_secs(hours * 3600 + minutes * 60);
    let t = humantime::parse_rfc3339_weak(&format!("{local}Z")).ok()?;
    match offset[0] {
        // A time east of UTC is that much earlier in UTC. A `+` left
        // unencoded in a URL arrives as a space.
        b'+' | b' ' => t.checked_sub(shift),
        b'-' => t.checked_add(shift),
        _ => None,
    }
}

/// An RFC 3339 time, or a duration meaning that long ago.
fn time(v: &str) -> Result<u64, String> {
    let t = if let Ok(d) = humantime::parse_duration(v) {
        SystemTime::now().checked_sub(d)
    } else {
        rfc3339(v)
    };
    t.and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_nanos() as u64)
        .ok_or_else(|| format!("bad time '{v}': expected RFC 3339 or a duration such as 5m"))
}

fn number<T: std::str::FromStr>(k: &str, v: &str) -> Result<T, String> {
    v.parse()
        .map_err(|_| format!("bad value '{v}' for '{k}': expected a number"))
}

fn finite(k: &str, v: &str) -> Result<f64, String> {
    let n: f64 = number(k, v)?;
    if n.is_finite() {
        Ok(n)
    } else {
        Err(format!("bad value '{v}' for '{k}': expected a number"))
    }
}

/// A bound on a metric value. Integers stay integers, so a 64 bit
/// counter is compared exactly.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Bound {
    Int(i64),
    Float(f64),
}

/// How an integer compares with a finite float, without turning the
/// integer into a float, which rounds above 2^53.
fn int_to_float(i: i64, f: f64) -> std::cmp::Ordering {
    use std::cmp::Ordering::{Greater, Less};
    // 2^63 is the first float above every i64.
    const LIMIT: f64 = 9_223_372_036_854_775_808.0;
    if f.is_nan() || f >= LIMIT {
        return Less;
    }
    if f < -LIMIT {
        return Greater;
    }
    // Within range, the whole part of the float is an i64 exactly.
    let whole = f.trunc();
    i.cmp(&(whole as i64)).then(0.0_f64.total_cmp(&(f - whole)))
}

impl Bound {
    fn parse(k: &str, v: &str) -> Result<Bound, String> {
        match v.parse::<i64>() {
            Ok(i) => Ok(Bound::Int(i)),
            Err(_) => finite(k, v).map(Bound::Float),
        }
    }

    /// How a JSON number compares with the bound; None if it is not
    /// a number.
    pub fn compare(&self, value: &Json) -> Option<std::cmp::Ordering> {
        match (value.as_i64(), self) {
            (Some(v), Bound::Int(b)) => Some(v.cmp(b)),
            (Some(v), Bound::Float(b)) => Some(int_to_float(v, *b)),
            (None, Bound::Int(b)) => Some(int_to_float(*b, value.as_f64()?).reverse()),
            (None, Bound::Float(b)) => value.as_f64()?.partial_cmp(b),
        }
    }
}

impl Params {
    /// Parses a query string. A parameter the endpoint does not take is an
    /// error, so a misspelled filter cannot silently match everything.
    pub fn parse(pairs: Vec<(String, String)>, allowed: &[&str]) -> Result<Params, String> {
        let mut p = Params::default();
        for (k, v) in pairs {
            if !allowed.contains(&k.as_str()) {
                return Err(format!(
                    "unknown parameter '{k}', expected one of: {}",
                    allowed.join(", ")
                ));
            }
            match k.as_str() {
                "service" => p.service = Some(v),
                "since" => p.since = Some(time(&v)?),
                "until" => p.until = Some(time(&v)?),
                "attr" => p.attrs.push(AttrFilter::parse(&v)?),
                "resource" => p.resource.push(AttrFilter::parse(&v)?),
                "limit" => p.limit = Some(number(&k, &v)?),
                "severity" => {
                    p.severity = Some(match severity_from_name(&v) {
                        Some(n) => n,
                        None => number(&k, &v)?,
                    })
                }
                "q" => p.q = Some(v.to_lowercase()),
                "regex" => p.regex = Some(pattern(&v)?),
                "trace_id" => p.trace_id = Some(v.to_lowercase()),
                "span_id" => p.span_id = Some(v.to_lowercase()),
                "name" => p.name = Some(v),
                "status" => {
                    if !["unset", "ok", "error"].contains(&v.as_str()) {
                        return Err(format!("bad status '{v}': expected unset, ok or error"));
                    }
                    p.status = Some(v)
                }
                "kind" => p.kind = Some(v.to_lowercase()),
                "quantile" => {
                    for part in v.split(',') {
                        let q: f64 = number(&k, part.trim())?;
                        if !(0.0..=1.0).contains(&q) {
                            return Err(format!("quantile {q} is outside 0..1"));
                        }
                        p.quantiles.push(q);
                    }
                }
                "points" => p.points = Some(number(&k, &v)?),
                "signal" => p.signal = Some(v),
                "count" => p.count = Some(number(&k, &v)?),
                "timeout" => p.timeout = Some(duration(&v)?),
                "within" => p.within = Some(duration(&v)?),
                "after_seq" => p.after_seq = Some(number(&k, &v)?),
                "min_duration" => p.min_duration = Some(duration(&v)?),
                "max_duration" => p.max_duration = Some(duration(&v)?),
                "sort" => p.sort = Some(v),
                "min" => p.min = Some(number(&k, &v)?),
                "max" => p.max = Some(number(&k, &v)?),
                "value_min" => p.value_min = Some(Bound::parse(&k, &v)?),
                "value_max" => p.value_max = Some(Bound::parse(&k, &v)?),
                "factor" => p.factor = Some(finite(&k, &v)?),
                "format" => match v.as_str() {
                    "text" => p.text = true,
                    "json" => p.text = false,
                    _ => return Err(format!("bad format '{v}': expected json or text")),
                },
                other => return Err(format!("parameter '{other}' is not handled")),
            }
        }
        Ok(p)
    }

    fn base(&self, seq: u64, res: &Resource, attrs: &Attrs, time_ns: u64) -> bool {
        let eq = |set: &Attrs, want: &[AttrFilter]| want.iter().all(|f| f.matches(set));
        self.after_seq.is_none_or(|a| seq > a)
            && self.service.as_ref().is_none_or(|s| *s == res.service)
            && self.since.is_none_or(|t| time_ns >= t)
            && self.until.is_none_or(|t| time_ns <= t)
            && eq(attrs, &self.attrs)
            && eq(&res.attributes, &self.resource)
    }

    pub fn log(&self, l: &LogEntry) -> bool {
        self.base(l.seq, &l.resource, &l.attributes, l.effective_time())
            && self.severity.is_none_or(|s| l.effective_severity() >= s)
            && self.trace_id.as_ref().is_none_or(|t| *t == l.trace_id)
            && self.span_id.as_ref().is_none_or(|s| *s == l.span_id)
            && self
                .q
                .as_ref()
                .is_none_or(|q| l.body.as_text().to_lowercase().contains(q))
            && self
                .regex
                .as_ref()
                .is_none_or(|r| r.is_match(&l.body.as_text()))
    }

    pub fn point(&self, p: &MetricPoint) -> bool {
        self.base(p.seq, &p.resource, &p.attributes, p.effective_time())
            && self.name.as_ref().is_none_or(|n| *n == p.name)
    }

    /// The `sort` value, which must be one of `allowed`; the first is
    /// the default.
    pub fn sort_by<'a>(&'a self, allowed: &[&'a str]) -> Result<&'a str, String> {
        match self.sort.as_deref() {
            None => Ok(allowed[0]),
            Some(s) if allowed.contains(&s) => Ok(s),
            Some(s) => Err(format!(
                "bad sort '{s}': expected one of {}",
                allowed.join(", ")
            )),
        }
    }

    /// Whether a duration is inside `min_duration..=max_duration`.
    pub fn duration_ok(&self, d: Duration) -> bool {
        self.min_duration.is_none_or(|m| d >= m) && self.max_duration.is_none_or(|m| d <= m)
    }

    pub fn span(&self, s: &SpanEntry) -> bool {
        self.base(s.seq, &s.resource, &s.attributes, s.start_ns)
            && self.duration_ok(Duration::from_nanos(s.end_ns.saturating_sub(s.start_ns)))
            && self.name.as_ref().is_none_or(|n| *n == s.name)
            && self.trace_id.as_ref().is_none_or(|t| *t == s.trace_id)
            && self.span_id.as_ref().is_none_or(|i| *i == s.span_id)
            && self.kind.as_ref().is_none_or(|k| k == s.kind)
            && self
                .status
                .as_ref()
                .is_none_or(|st| st == s.status.as_str())
    }
}

/// A quantile estimate from `(lower, upper, count)` buckets in ascending
/// order, interpolating linearly inside the bucket the rank falls in.
pub fn quantile(buckets: &[(f64, f64, u64)], q: f64) -> Option<f64> {
    // Counts come from the sender and are summed as floats, so a huge
    // one cannot overflow.
    let total: f64 = buckets.iter().map(|b| b.2 as f64).sum();
    if total == 0.0 {
        return None;
    }
    let rank = q * total;
    let mut seen = 0f64;
    let mut last = None;
    for &(lower, upper, count) in buckets {
        if count == 0 {
            continue;
        }
        last = Some((lower, upper));
        let count = count as f64;
        if seen + count >= rank {
            if lower.is_infinite() {
                return Some(upper);
            }
            if upper.is_infinite() {
                return Some(lower);
            }
            let into = (rank - seen).max(0.0) / count;
            return Some(lower + (upper - lower) * into);
        }
        seen += count;
    }
    last.map(|(lower, upper)| if upper.is_finite() { upper } else { lower })
}

fn exp_bucket_list(scale: i32, b: &ExpBuckets) -> Vec<(f64, f64, u64)> {
    let base = 2f64.powf(2f64.powf(-f64::from(scale)));
    b.counts
        .iter()
        .enumerate()
        .map(|(i, c)| {
            let index = b.offset as f64 + i as f64;
            (base.powf(index), base.powf(index + 1.0), *c)
        })
        .collect()
}

/// Quantile estimate for a histogram point, clamped to min and max when
/// the sender reported them. None for the other point kinds.
pub fn point_quantile(data: &PointData, q: f64) -> Option<f64> {
    let (buckets, min, max) = match data {
        PointData::Histogram {
            bounds,
            counts,
            min,
            max,
            ..
        } => {
            let mut buckets = Vec::with_capacity(counts.len());
            for (i, c) in counts.iter().enumerate() {
                let lower = if i == 0 {
                    min.unwrap_or(f64::NEG_INFINITY)
                } else {
                    bounds.get(i - 1).copied().unwrap_or(f64::INFINITY)
                };
                let upper = bounds
                    .get(i)
                    .copied()
                    .unwrap_or(max.unwrap_or(f64::INFINITY));
                buckets.push((lower, upper, *c));
            }
            (buckets, *min, *max)
        }
        PointData::ExpHistogram {
            scale,
            zero_count,
            positive,
            negative,
            min,
            max,
            ..
        } => {
            let mut buckets: Vec<(f64, f64, u64)> = exp_bucket_list(*scale, negative)
                .into_iter()
                .rev()
                .map(|(lower, upper, c)| (-upper, -lower, c))
                .collect();
            buckets.push((0.0, 0.0, *zero_count));
            buckets.extend(exp_bucket_list(*scale, positive));
            (buckets, *min, *max)
        }
        _ => return None,
    };
    let mut v = quantile(&buckets, q)?;
    if let Some(min) = min {
        v = v.max(min);
    }
    if let Some(max) = max {
        v = v.min(max);
    }
    Some(v)
}

/// One entry per trace, newest first, built from every span given.
pub fn trace_summaries(spans: &[Arc<SpanEntry>]) -> Vec<Json> {
    let mut by_trace: HashMap<&str, Vec<&Arc<SpanEntry>>> = HashMap::new();
    for s in spans {
        by_trace.entry(&s.trace_id).or_default().push(s);
    }
    let mut out: Vec<(u64, Json)> = by_trace
        .into_iter()
        .map(|(trace_id, spans)| {
            let start = spans.iter().map(|s| s.start_ns).min().unwrap_or(0);
            let end = spans.iter().map(|s| s.end_ns).max().unwrap_or(0);
            // The root may not have arrived yet, or may have been evicted.
            let root = spans
                .iter()
                .find(|s| s.parent_span_id.is_empty())
                .or_else(|| spans.iter().min_by_key(|s| s.start_ns));
            let errors = spans
                .iter()
                .filter(|s| s.status == SpanStatus::Error)
                .count();
            let status = if errors > 0 {
                "error"
            } else {
                root.map(|r| r.status.as_str()).unwrap_or("unset")
            };
            let services: BTreeSet<&str> =
                spans.iter().map(|s| s.resource.service.as_str()).collect();
            let summary = json!({
                "trace_id": trace_id,
                "root_name": root.map(|r| r.name.as_str()),
                "root_service": root.map(|r| r.resource.service.as_str()),
                "has_root": spans.iter().any(|s| s.parent_span_id.is_empty()),
                "services": services,
                "span_count": spans.len(),
                "error_count": errors,
                "start": time_json(start),
                "end": time_json(end),
                "duration_ms": duration_ms(start, end),
                "status": status,
            });
            (start, summary)
        })
        .collect();
    out.sort_by_key(|t| std::cmp::Reverse(t.0));
    out.into_iter().map(|(_, j)| j).collect()
}

fn text_time(ns: u64) -> String {
    time_json(ns).as_str().unwrap_or("-").to_owned()
}

fn text_attrs(attrs: &Attrs) -> String {
    attrs
        .iter()
        .map(|(k, v)| format!(" {k}={}", v.as_text()))
        .collect()
}

/// One log record on one line: time, severity, service, body, then the
/// attributes as `key=value`.
pub fn log_line(l: &LogEntry) -> String {
    let severity = match severity_name(l.effective_severity()) {
        "" => l.severity_text.as_str(),
        name => name,
    };
    format!(
        "{} {:<5} {} {}{}",
        text_time(l.effective_time()),
        severity,
        l.resource.service,
        l.body.as_text().replace('\n', "\\n"),
        text_attrs(&l.attributes),
    )
}

/// A trace as indented lines, one per span, from the output of
/// `trace_tree`. Each line has the offset from the start of the trace,
/// the span, its service, its duration and its self time.
pub fn tree_text(tree: &Json) -> String {
    let mut out = String::new();
    // Depth comes from the sender, so no recursion.
    let mut stack: Vec<(&Json, usize)> = tree
        .as_array()
        .map(|a| a.iter().rev().map(|n| (n, 0)).collect())
        .unwrap_or_default();
    while let Some((node, depth)) = stack.pop() {
        let ms = |key: &str| node[key].as_f64().unwrap_or(0.0);
        let text = |key: &str| node[key].as_str().unwrap_or("");
        out.push_str(&format!(
            "{:>10.1}ms {}{} [{}] {:.1}ms self={:.1}ms",
            ms("offset_ms"),
            "  ".repeat(depth),
            text("name"),
            text("service"),
            ms("duration_ms"),
            ms("self_ms"),
        ));
        if text("status") == "error" {
            out.push_str(" ERROR");
        }
        if node["orphan"] == true {
            out.push_str(" (parent not stored)");
        }
        if let Some(parent) = node["continues"].as_str() {
            out.push_str(&format!(" (continues under {parent})"));
        }
        out.push('\n');
        if let Some(children) = node["children"].as_array() {
            stack.extend(children.iter().rev().map(|c| (c, depth + 1)));
        }
    }
    out
}

/// Attributes that name what a client span called, most specific first.
const PEER_ATTRIBUTES: &[&str] = &[
    "peer.service",
    "db.system.name",
    "db.system",
    "messaging.system",
    "server.address",
    "net.peer.name",
];

/// Which service calls which. An edge comes from a span whose parent
/// belongs to another service. A client span that no stored span
/// answers gives an edge to what its attributes name, marked
/// `external`, which is how a database or an uninstrumented service
/// shows up.
pub fn service_graph(spans: &[Arc<SpanEntry>]) -> Json {
    #[derive(Default)]
    struct Edge {
        errors: usize,
        ms: Vec<f64>,
    }
    let by_id: HashMap<(&str, &str), &SpanEntry> = spans
        .iter()
        .map(|s| ((s.trace_id.as_str(), s.span_id.as_str()), &**s))
        .collect();
    let mut edges: BTreeMap<(String, String), Edge> = BTreeMap::new();
    let mut add = |from: &str, to: String, s: &SpanEntry| {
        let e = edges.entry((from.to_owned(), to)).or_default();
        e.errors += usize::from(s.status == SpanStatus::Error);
        e.ms.push(duration_ms(s.start_ns, s.end_ns));
    };
    // Client spans that a stored server or consumer span answers,
    // whichever service that span belongs to.
    let mut answered: std::collections::HashSet<(&str, &str)> = Default::default();
    for s in spans {
        let parent = (s.trace_id.as_str(), s.parent_span_id.as_str());
        let Some(p) = by_id.get(&parent) else {
            continue;
        };
        if matches!(s.kind, "server" | "consumer") {
            answered.insert(parent);
        }
        if p.resource.service != s.resource.service {
            answered.insert(parent);
            add(&p.resource.service, s.resource.service.clone(), s);
        }
    }
    for s in spans {
        if !matches!(s.kind, "client" | "producer")
            || answered.contains(&(s.trace_id.as_str(), s.span_id.as_str()))
        {
            continue;
        }
        let peer = PEER_ATTRIBUTES
            .iter()
            .find_map(|k| attr_get(&s.attributes, k))
            .map(Value::as_text);
        if let Some(peer) = peer.filter(|p| !p.is_empty()) {
            add(&s.resource.service, peer, s);
        }
    }
    let services: BTreeSet<&str> = spans.iter().map(|s| s.resource.service.as_str()).collect();
    let list: Vec<Json> = edges
        .iter_mut()
        .map(|((from, to), e)| {
            e.ms.sort_by(f64::total_cmp);
            json!({
                "from": from,
                "to": to,
                // A target that sent no spans of its own.
                "external": !services.contains(to.as_str()),
                "calls": e.ms.len(),
                "errors": e.errors,
                "duration_ms": {
                    "p50": nearest_rank(&e.ms, 0.5),
                    "p95": nearest_rank(&e.ms, 0.95),
                },
            })
        })
        .collect();
    let external: BTreeSet<&str> = edges
        .keys()
        .map(|(_, to)| to.as_str())
        .filter(|to| !services.contains(to))
        .collect();
    json!({ "services": services, "external": external, "edges": list })
}

/// A log body with the parts that vary from one occurrence to the next
/// replaced: numbers by `<n>`, UUIDs by `<uuid>` and other hex ids by
/// `<hex>`.
pub fn mask(body: &str) -> String {
    // A UUID, a decimal with an optional unit, or a run of letters and
    // digits. What kind of run it is gets decided below. The UUID takes
    // a number and dot in front of it along, or the decimal alternative
    // would claim them and the start of the UUID with them.
    static TOKEN: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(
            r"(?:\b[0-9]+\.)?\b[0-9a-fA-F]{8}-(?:[0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}\b|[0-9]+\.[0-9]+[A-Za-z]*\b|[0-9A-Za-z]+",
        )
        .expect("a valid pattern")
    });
    TOKEN
        .replace_all(body, |c: &regex::Captures| {
            let m = &c[0];
            let digits = m.bytes().filter(u8::is_ascii_digit).count();
            if digits == 0 {
                return m.to_owned();
            }
            if m.len() >= 36 && m.contains('-') {
                let numbered = m.len() > 36;
                return format!("{}<uuid>", if numbered { "<n>." } else { "" });
            }
            if m.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
                return "<n>".to_owned();
            }
            let hex = |t: &str| t.bytes().all(|b| b.is_ascii_hexdigit());
            let prefixed = m
                .strip_prefix("0x")
                .or_else(|| m.strip_prefix("0X"))
                .is_some_and(|rest| !rest.is_empty() && hex(rest));
            // Short runs such as `b2` or `c4` are more often names.
            if prefixed || (hex(m) && m.len() >= 6) {
                return "<hex>".to_owned();
            }
            // A name with numbers in it, or a number with a unit: keep
            // the letters and mask each number.
            let mut out = String::with_capacity(m.len());
            let mut in_number = false;
            for ch in m.chars() {
                let numeric = ch.is_ascii_digit() || (ch == '.' && in_number);
                if numeric && !in_number {
                    out.push_str("<n>");
                }
                if !numeric {
                    out.push(ch);
                }
                in_number = numeric;
            }
            out
        })
        .into_owned()
}

fn pattern_of(l: &LogEntry) -> String {
    match attr_get(&l.attributes, "{OriginalFormat}") {
        Some(template) => template.as_text(),
        None => mask(&l.body.as_text()),
    }
}

/// What the records after sequence number `after` show that the ones up
/// to it did not: log patterns, failing operations, services and metric
/// names seen for the first time, and services that have gone quiet.
/// Each list is cut to `limit`.
pub fn diff(
    logs: &[Arc<LogEntry>],
    spans: &[Arc<SpanEntry>],
    points: &[Arc<MetricPoint>],
    after: u64,
    limit: usize,
) -> Json {
    fn split<T>(items: &[Arc<T>], seq: impl Fn(&T) -> u64, after: u64) -> (&[Arc<T>], &[Arc<T>]) {
        // Records are stored in sequence order.
        items.split_at(items.partition_point(|i| seq(i) <= after))
    }
    let (old_logs, new_logs) = split(logs, |l| l.seq, after);
    let (old_spans, new_spans) = split(spans, |s| s.seq, after);
    let (old_points, new_points) = split(points, |p| p.seq, after);

    let known: std::collections::HashSet<String> = old_logs.iter().map(|l| pattern_of(l)).collect();
    let mut patterns = log_patterns(new_logs);
    patterns.retain(|p| p["pattern"].as_str().is_some_and(|s| !known.contains(s)));
    // Errors before warnings before the rest, each most frequent first.
    patterns.sort_by_key(|p| {
        std::cmp::Reverse(severity_from_name(p["severity"].as_str().unwrap_or("")).unwrap_or(0))
    });

    let failed = |spans: &[Arc<SpanEntry>]| {
        let mut m: BTreeMap<(String, String, &str), (usize, String)> = BTreeMap::new();
        for s in spans.iter().filter(|s| s.status == SpanStatus::Error) {
            let e = m
                .entry((s.resource.service.clone(), s.name.clone(), s.kind))
                .or_insert((0, s.trace_id.clone()));
            e.0 += 1;
            e.1.clone_from(&s.trace_id);
        }
        m
    };
    let failed_before = failed(old_spans);
    let failing: Vec<Json> = failed(new_spans)
        .into_iter()
        .filter(|(key, _)| !failed_before.contains_key(key))
        .map(|((service, name, kind), (errors, trace_id))| {
            json!({
                "service": service,
                "name": name,
                "kind": kind,
                "errors": errors,
                "trace_id": trace_id,
            })
        })
        .collect();

    let services = |l: &[Arc<LogEntry>], s: &[Arc<SpanEntry>], p: &[Arc<MetricPoint>]| {
        let mut set: BTreeSet<String> = l.iter().map(|x| x.resource.service.clone()).collect();
        set.extend(s.iter().map(|x| x.resource.service.clone()));
        set.extend(p.iter().map(|x| x.resource.service.clone()));
        set
    };
    let before = services(old_logs, old_spans, old_points);
    let now = services(new_logs, new_spans, new_points);

    let names = |p: &[Arc<MetricPoint>]| -> BTreeSet<(String, String)> {
        p.iter()
            .map(|x| (x.resource.service.clone(), x.name.clone()))
            .collect()
    };
    let old_names = names(old_points);
    let new_metrics: Vec<Json> = names(new_points)
        .difference(&old_names)
        .map(|(service, name)| json!({ "service": service, "name": name }))
        .collect();

    let cut = |mut v: Vec<Json>| {
        let total = v.len();
        v.truncate(limit);
        json!({ "total": total, "items": v })
    };
    json!({
        "after_seq": after,
        "records": {
            "logs": new_logs.len(),
            "error_logs": new_logs.iter().filter(|l| l.effective_severity() >= 17).count(),
            "spans": new_spans.len(),
            "error_spans": new_spans.iter().filter(|s| s.status == SpanStatus::Error).count(),
            "metric_points": new_points.len(),
        },
        "new_log_patterns": cut(patterns),
        "new_failing_operations": cut(failing),
        "new_metrics": cut(new_metrics),
        "new_services": cut(now.difference(&before).map(|s| json!(s)).collect()),
        "quiet_services": cut(before.difference(&now).map(|s| json!(s)).collect()),
    })
}

/// Logs grouped by message pattern, most frequent first. The pattern is
/// the message template when the sender attached one, as .NET does in
/// `{OriginalFormat}`, and the masked body otherwise.
pub fn log_patterns(logs: &[Arc<LogEntry>]) -> Vec<Json> {
    struct Group<'a> {
        count: usize,
        severity: i32,
        services: BTreeSet<&'a str>,
        first_ns: u64,
        last: &'a LogEntry,
    }
    let mut groups: HashMap<String, Group> = HashMap::new();
    for l in logs {
        let g = groups.entry(pattern_of(l)).or_insert(Group {
            count: 0,
            severity: 0,
            services: BTreeSet::new(),
            first_ns: l.effective_time(),
            last: l,
        });
        g.count += 1;
        g.severity = g.severity.max(l.effective_severity());
        g.services.insert(&l.resource.service);
        g.first_ns = g.first_ns.min(l.effective_time());
        g.last = l;
    }
    let mut out: Vec<(usize, u64, Json)> = groups
        .into_iter()
        .map(|(pattern, g)| {
            let j = json!({
                "pattern": pattern,
                "count": g.count,
                "severity": severity_name(g.severity),
                "services": g.services,
                "first": time_json(g.first_ns),
                "last": time_json(g.last.effective_time()),
                "example": { "seq": g.last.seq, "body": g.last.body.to_json() },
            });
            (g.count, g.last.seq, j)
        })
        .collect();
    // Most frequent first, the more recent of equals first.
    out.sort_by_key(|g| std::cmp::Reverse((g.0, g.1)));
    out.into_iter().map(|(_, _, j)| j).collect()
}

/// The value at quantile `q` of an ascending list, by nearest rank.
fn nearest_rank(sorted: &[f64], q: f64) -> f64 {
    let rank = (q * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

/// Span statistics per service, span name and kind: how many, how many
/// failed and how long they took. `sort` is `name`, `count`, `errors`
/// or `duration` (by p95), the last three largest first.
pub fn operations(spans: &[Arc<SpanEntry>], sort: &str) -> Vec<Json> {
    let mut groups: BTreeMap<(&str, &str, &str), Vec<&SpanEntry>> = BTreeMap::new();
    for s in spans {
        groups
            .entry((&s.resource.service, &s.name, s.kind))
            .or_default()
            .push(s);
    }
    let mut out: Vec<Json> = groups
        .into_iter()
        .map(|((service, name, kind), spans)| {
            let mut ms: Vec<f64> = spans
                .iter()
                .map(|s| duration_ms(s.start_ns, s.end_ns))
                .collect();
            ms.sort_by(f64::total_cmp);
            let errors = spans
                .iter()
                .filter(|s| s.status == SpanStatus::Error)
                .count();
            let last = spans.iter().map(|s| s.start_ns).max().unwrap_or(0);
            json!({
                "service": service,
                "name": name,
                "kind": kind,
                "count": spans.len(),
                "errors": errors,
                "error_rate": errors as f64 / spans.len() as f64,
                "duration_ms": {
                    "p50": nearest_rank(&ms, 0.5),
                    "p95": nearest_rank(&ms, 0.95),
                    "p99": nearest_rank(&ms, 0.99),
                    "max": ms[ms.len() - 1],
                },
                "last_start": time_json(last),
            })
        })
        .collect();
    let key = |j: &Json| match sort {
        "count" => j["count"].as_f64(),
        "errors" => j["errors"].as_f64(),
        "duration" => j["duration_ms"]["p95"].as_f64(),
        _ => None,
    };
    if sort != "name" {
        out.sort_by(|a, b| key(b).unwrap_or(0.0).total_cmp(&key(a).unwrap_or(0.0)));
    }
    out
}

/// Nanoseconds of `[start, end]` not covered by any of `children`.
fn self_ns(start: u64, end: u64, mut children: Vec<(u64, u64)>) -> u64 {
    // Times come from the sender, so a span may end before it starts.
    if end <= start {
        return 0;
    }
    children.sort();
    let mut covered = 0;
    let mut at = start;
    for (s, e) in children {
        let s = s.clamp(at, end);
        let e = e.clamp(s, end);
        covered += e - s;
        at = e;
    }
    (end - start).saturating_sub(covered)
}

/// How deep `trace_tree` nests before it starts a new top level entry.
/// Each level is two levels of JSON, an object and its `children`
/// array, and common parsers stop at 128.
pub const MAX_TREE_DEPTH: usize = 50;

/// The spans of one trace nested under their parents, siblings ordered
/// by start time. A span whose parent is not stored becomes a root and
/// is marked `orphan`. A span below `MAX_TREE_DEPTH` levels becomes a
/// root too, with its parent's id in `continues`.
pub fn trace_tree(spans: &[Arc<SpanEntry>]) -> Json {
    let origin = spans.iter().map(|s| s.start_ns).min().unwrap_or(0);
    let mut order: Vec<usize> = (0..spans.len()).collect();
    order.sort_by_key(|&i| spans[i].start_ns);
    let index: HashMap<&str, usize> = order
        .iter()
        .rev()
        .map(|&i| (spans[i].span_id.as_str(), i))
        .collect();
    let mut children: Vec<Vec<usize>> = vec![Vec::new(); spans.len()];
    let mut roots = Vec::new();
    for &i in &order {
        let parent = spans[i].parent_span_id.as_str();
        match index.get(parent) {
            Some(&p) if p != i => children[p].push(i),
            _ => roots.push(i),
        }
    }
    // Built bottom up with an explicit stack: depth comes from the
    // sender, and a parent cycle must not loop.
    const NEW: u8 = 0;
    const OPEN: u8 = 1;
    const DONE: u8 = 2;
    let mut state = vec![NEW; spans.len()];
    let mut built: Vec<Option<Json>> = vec![None; spans.len()];
    let mut out = Vec::new();
    // A span nested deeper than the limit starts a new top level entry,
    // because JSON nested without bound cannot be written or parsed.
    let mut cut = vec![false; spans.len()];
    let mut starts: std::collections::VecDeque<usize> = roots.iter().copied().collect();
    // Spans left over after the roots are in a cycle; each cycle is
    // entered at its earliest span.
    let mut leftover = order.iter().copied();
    while let Some(start) = starts.pop_front().or_else(|| leftover.next()) {
        if state[start] != NEW {
            continue;
        }
        let mut stack = vec![(start, 1usize)];
        while let Some(&(i, depth)) = stack.last() {
            if state[i] == NEW {
                state[i] = OPEN;
                let unseen = children[i].iter().copied().filter(|&c| state[c] == NEW);
                if depth == MAX_TREE_DEPTH {
                    for c in unseen {
                        cut[c] = true;
                        starts.push_back(c);
                    }
                } else {
                    let below: Vec<usize> = unseen.collect();
                    stack.extend(below.into_iter().rev().map(|c| (c, depth + 1)));
                }
                continue;
            }
            stack.pop();
            if state[i] != OPEN {
                continue;
            }
            state[i] = DONE;
            let s = &spans[i];
            let kids: Vec<usize> = children[i]
                .iter()
                .copied()
                .filter(|&c| built[c].is_some())
                .collect();
            // Children moved to the top level still cover this span.
            let intervals = children[i]
                .iter()
                .filter(|&&c| built[c].is_some() || cut[c])
                .map(|&c| (spans[c].start_ns, spans[c].end_ns))
                .collect();
            let mut node = json!({
                "span_id": s.span_id,
                "name": s.name,
                "service": s.resource.service,
                "kind": s.kind,
                "status": s.status.as_str(),
                "offset_ms": duration_ms(origin, s.start_ns),
                "duration_ms": duration_ms(s.start_ns, s.end_ns),
                "self_ms": self_ns(s.start_ns, s.end_ns, intervals) as f64 / 1e6,
            });
            if i == start && cut[i] {
                node["continues"] = json!(s.parent_span_id);
            } else if i == start && !s.parent_span_id.is_empty() {
                node["orphan"] = json!(true);
            }
            node["children"] = kids.iter().filter_map(|&c| built[c].take()).collect();
            built[i] = Some(node);
        }
        out.extend(built[start].take());
    }
    Json::Array(out)
}

/// A first look at what is stored: counts per service, then the most
/// recent error logs and error traces, newest first.
/// `trace_spans` is every span of the traces `spans` belong to, so a
/// trace is judged whole even when a filter selected part of it.
pub fn overview(
    logs: &[Arc<LogEntry>],
    spans: &[Arc<SpanEntry>],
    points: &[Arc<MetricPoint>],
    trace_spans: &[Arc<SpanEntry>],
    recent: usize,
) -> Json {
    #[derive(Default)]
    struct Svc<'a> {
        last_ns: u64,
        logs: usize,
        log_warnings: usize,
        log_errors: usize,
        spans: usize,
        span_errors: usize,
        traces: BTreeSet<&'a str>,
        error_traces: BTreeSet<&'a str>,
        metrics: BTreeSet<&'a str>,
        points: usize,
    }
    let failed: std::collections::HashSet<&str> = trace_spans
        .iter()
        .filter(|s| s.status == SpanStatus::Error)
        .map(|s| s.trace_id.as_str())
        .collect();
    let mut by_service: BTreeMap<&str, Svc> = BTreeMap::new();
    for l in logs {
        let s = by_service.entry(&l.resource.service).or_default();
        s.last_ns = s.last_ns.max(l.received_ns);
        s.logs += 1;
        match l.effective_severity() {
            17.. => s.log_errors += 1,
            13..=16 => s.log_warnings += 1,
            _ => {}
        }
    }
    for sp in spans {
        let s = by_service.entry(&sp.resource.service).or_default();
        s.last_ns = s.last_ns.max(sp.received_ns);
        s.spans += 1;
        s.traces.insert(&sp.trace_id);
        if sp.status == SpanStatus::Error {
            s.span_errors += 1;
        }
        // In error if any span of the trace is, in whichever service.
        if failed.contains(sp.trace_id.as_str()) {
            s.error_traces.insert(&sp.trace_id);
        }
    }
    for p in points {
        let s = by_service.entry(&p.resource.service).or_default();
        s.last_ns = s.last_ns.max(p.received_ns);
        s.points += 1;
        s.metrics.insert(&p.name);
    }
    let services: Vec<Json> = by_service
        .into_iter()
        .map(|(name, s)| {
            json!({
                "service": name,
                "last_seen": time_json(s.last_ns),
                "logs": { "total": s.logs, "warnings": s.log_warnings, "errors": s.log_errors },
                "spans": { "total": s.spans, "errors": s.span_errors },
                "traces": { "total": s.traces.len(), "errors": s.error_traces.len() },
                "metrics": { "names": s.metrics.len(), "points": s.points },
            })
        })
        .collect();
    let error_logs: Vec<Json> = logs
        .iter()
        .rev()
        .filter(|l| l.effective_severity() >= 17)
        .take(recent)
        .map(|l| {
            let full = l.to_json();
            json!({
                "seq": full["seq"],
                "time": full["time"],
                "service": full["service"],
                "severity_text": full["severity_text"],
                "body": full["body"],
                "attributes": full["attributes"],
                "trace_id": full["trace_id"],
            })
        })
        .collect();
    let error_traces: Vec<Json> = trace_summaries(trace_spans)
        .into_iter()
        .filter(|t| t["status"] == "error")
        .take(recent)
        .collect();
    json!({
        "services": services,
        "recent_error_logs": error_logs,
        "recent_error_traces": error_traces,
    })
}

/// What tells one series of a metric from another: the resource, the
/// scope and the point attributes.
type SeriesKey<'a> = (&'a str, &'a str, &'a str, &'a str);

fn series_key(p: &MetricPoint) -> SeriesKey<'_> {
    (
        &p.resource.key,
        &p.scope.name,
        &p.scope.version,
        &p.attr_key,
    )
}

/// Metric names per service, with what kind each is and how much is stored.
pub fn metric_list(points: &[Arc<MetricPoint>]) -> Vec<Json> {
    struct Agg<'a> {
        last: &'a MetricPoint,
        series: BTreeSet<SeriesKey<'a>>,
        points: usize,
    }
    let mut by_metric: BTreeMap<(&str, &str), Agg> = BTreeMap::new();
    for p in points {
        let a = by_metric
            .entry((&p.resource.service, &p.name))
            .or_insert(Agg {
                last: p,
                series: BTreeSet::new(),
                points: 0,
            });
        a.last = p;
        a.series.insert(series_key(p));
        a.points += 1;
    }
    by_metric
        .into_iter()
        .map(|((service, name), a)| {
            json!({
                "service": service,
                "name": name,
                "kind": a.last.kind.as_str(),
                "unit": a.last.unit,
                "description": a.last.description,
                "temporality": a.last.temporality,
                "monotonic": a.last.monotonic,
                "series": a.series.len(),
                "points": a.points,
                "last_time": time_json(a.last.effective_time()),
            })
        })
        .collect()
}

/// What a rate is taken over: the value of a monotonic sum, or the
/// number of observations of a histogram.
fn counter_value(p: &MetricPoint) -> Option<f64> {
    match &p.data {
        PointData::Number(Some(n)) if p.kind == MetricKind::Sum && p.monotonic == Some(true) => {
            Some(match *n {
                Number::Int(i) => i as f64,
                Number::Double(d) => d,
            })
        }
        PointData::Histogram { count, .. } | PointData::ExpHistogram { count, .. } => {
            Some(*count as f64)
        }
        _ => None,
    }
}

/// How much a counter series grew over its points and how fast. Null
/// for other kinds, and for a cumulative series with a single point.
fn rate(pts: &[&MetricPoint]) -> Json {
    let Some(values) = pts
        .iter()
        .map(|p| counter_value(p))
        .collect::<Option<Vec<f64>>>()
    else {
        return Json::Null;
    };
    let (first, last) = (pts[0], pts[pts.len() - 1]);
    let (increase, from_ns) = if last.temporality == Some("delta") {
        // Each delta point is growth since its own start time.
        let from = if first.start_ns != 0 {
            first.start_ns
        } else {
            first.effective_time()
        };
        (values.iter().sum::<f64>(), from)
    } else {
        if pts.len() < 2 {
            return Json::Null;
        }
        let mut increase = 0.0;
        for i in 1..pts.len() {
            let restarted = pts[i - 1].start_ns != 0 && pts[i].start_ns > pts[i - 1].start_ns;
            // After a restart the counter began again from zero.
            increase += if restarted || values[i] < values[i - 1] {
                values[i]
            } else {
                values[i] - values[i - 1]
            };
        }
        (increase, first.effective_time())
    };
    let window_ns = last.effective_time().saturating_sub(from_ns);
    if window_ns == 0 {
        return Json::Null;
    }
    let window_s = window_ns as f64 / 1e9;
    json!({
        "increase": increase,
        "window_s": window_s,
        "per_second": increase / window_s,
    })
}

/// Points grouped into series by service, metric name, resource, scope
/// and attribute set. Each series carries its latest point and up to
/// `max_points` recent ones.
pub fn series_list(points: &[Arc<MetricPoint>], quantiles: &[f64], max_points: usize) -> Vec<Json> {
    let mut by_series: BTreeMap<(&str, &str, SeriesKey), Vec<&MetricPoint>> = BTreeMap::new();
    for p in points {
        by_series
            .entry((&p.resource.service, &p.name, series_key(p)))
            .or_default()
            .push(p);
    }
    by_series
        .into_values()
        .map(|pts| {
            let latest = pts[pts.len() - 1];
            // A cumulative series that restarts reports a new start time.
            let resets = pts
                .windows(2)
                .filter(|w| w[0].start_ns != 0 && w[1].start_ns > w[0].start_ns)
                .count();
            let tail = &pts[pts.len().saturating_sub(max_points)..];
            json!({
                "service": latest.resource.service,
                "name": latest.name,
                "kind": latest.kind.as_str(),
                "unit": latest.unit,
                "temporality": latest.temporality,
                "monotonic": latest.monotonic,
                "attributes": attrs_json(&latest.attributes),
                "resource": attrs_json(&latest.resource.attributes),
                "scope": latest.scope.name,
                "point_count": pts.len(),
                "resets": if latest.temporality == Some("cumulative") { json!(resets) } else { Json::Null },
                "rate": rate(&pts),
                "latest": latest.to_json(quantiles),
                "points": tail.iter().map(|p| p.to_json(quantiles)).collect::<Vec<_>>(),
            })
        })
        .collect()
}

/// The latest value of every series as one flat list: the number for
/// sums and gauges, count, sum and quantiles for histograms, and the
/// rate where the series has one.
pub fn metric_values(points: &[Arc<MetricPoint>], quantiles: &[f64]) -> Vec<Json> {
    series_list(points, quantiles, 0)
        .into_iter()
        .map(|s| {
            let mut m = serde_json::Map::new();
            for key in ["service", "name", "kind", "unit", "attributes"] {
                m.insert(key.to_owned(), s[key].clone());
            }
            // Tells apart series that differ only in the resource.
            let instance = &s["resource"]["service.instance.id"];
            if !instance.is_null() {
                m.insert("instance".to_owned(), instance.clone());
            }
            if s["scope"].as_str().is_some_and(|n| !n.is_empty()) {
                m.insert("scope".to_owned(), s["scope"].clone());
            }
            for key in ["value", "count", "sum", "min", "max", "quantiles", "time"] {
                if let Some(v) = s["latest"].get(key) {
                    m.insert(key.to_owned(), v.clone());
                }
            }
            m.insert("per_second".to_owned(), s["rate"]["per_second"].clone());
            Json::Object(m)
        })
        .collect()
}

/// One entry of `metric_values` on one line.
/// What tells one series from another, as text: service, name,
/// attributes, and the instance and scope where there are any.
pub fn series_label(v: &Json) -> String {
    let text = |j: &Json| match j {
        Json::String(s) => s.clone(),
        other => other.to_string(),
    };
    let mut line = format!("{} {}", text(&v["service"]), text(&v["name"]));
    if let Some(attrs) = v["attributes"].as_object().filter(|a| !a.is_empty()) {
        let pairs: Vec<String> = attrs
            .iter()
            .map(|(k, a)| format!("{k}={}", text(a)))
            .collect();
        line.push_str(&format!("{{{}}}", pairs.join(",")));
    }
    for key in ["instance", "scope"] {
        if let Some(value) = v.get(key) {
            line.push_str(&format!(" {key}={}", text(value)));
        }
    }
    line
}

pub fn value_line(v: &Json) -> String {
    let text = |j: &Json| match j {
        Json::String(s) => s.clone(),
        other => other.to_string(),
    };
    let mut line = series_label(v);
    if let Some(value) = v.get("value") {
        line.push_str(&format!(" {}", text(value)));
    } else {
        line.push_str(&format!(" count={} sum={}", v["count"], v["sum"]));
        for (q, at) in v["quantiles"].as_object().into_iter().flatten() {
            // 0.5 reads as p50, 0.999 as p99.9.
            let percent = q.parse::<f64>().map_or(0.0, |q| (q * 1e8).round() / 1e6);
            line.push_str(&format!(" p{percent}={at}"));
        }
    }
    if let Some(unit) = v["unit"].as_str().filter(|u| !u.is_empty()) {
        line.push_str(&format!(" {unit}"));
    }
    if let Some(rate) = v["per_second"].as_f64() {
        line.push_str(&format!(" ({rate:.3}/s)"));
    }
    line
}

/// Distinct values remembered per attribute key. New values past this
/// are not counted, and the key is marked `distinct_capped`.
const MAX_VALUES_PER_KEY: usize = 1000;

/// Which attribute keys a set of records carries, most frequent first,
/// each with how many records have it and its most common values.
pub fn attribute_summary<'a>(sets: impl Iterator<Item = &'a Attrs>, top: usize) -> Vec<Json> {
    #[derive(Default)]
    struct Key {
        count: usize,
        values: HashMap<String, usize>,
        capped: bool,
    }
    let mut keys: BTreeMap<&str, Key> = BTreeMap::new();
    for set in sets {
        for (k, v) in set {
            let key = keys.entry(k).or_default();
            key.count += 1;
            let text = v.as_text();
            if let Some(n) = key.values.get_mut(&text) {
                *n += 1;
            } else if key.values.len() < MAX_VALUES_PER_KEY {
                key.values.insert(text, 1);
            } else {
                key.capped = true;
            }
        }
    }
    let mut out: Vec<(usize, Json)> = keys
        .into_iter()
        .map(|(name, key)| {
            let mut values: Vec<(String, usize)> = key.values.into_iter().collect();
            let distinct = values.len();
            // Most common first, then by value so the order is stable.
            values.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            values.truncate(top);
            let j = json!({
                "key": name,
                "count": key.count,
                "distinct": distinct,
                "distinct_capped": key.capped,
                "values": values
                    .into_iter()
                    .map(|(value, count)| json!({ "value": value, "count": count }))
                    .collect::<Vec<_>>(),
            });
            (key.count, j)
        })
        .collect();
    out.sort_by_key(|k| std::cmp::Reverse(k.0));
    out.into_iter().map(|(_, j)| j).collect()
}

/// Exceptions recorded as `exception` span events or as log records
/// with an `exception.type` attribute, grouped by service, type and
/// masked message, most frequent first.
pub fn exceptions(
    spans: &[Arc<SpanEntry>],
    logs: &[Arc<LogEntry>],
    within: impl Fn(u64) -> bool,
) -> Vec<Json> {
    struct Group {
        count: usize,
        first_ns: u64,
        last_ns: u64,
        message: String,
        trace_id: String,
        span: Option<String>,
        stacktrace: Option<String>,
    }
    let mut groups: BTreeMap<(String, String, String), Group> = BTreeMap::new();
    let mut add = |service: &str, attrs: &Attrs, at: u64, trace_id: &str, span: Option<&str>| {
        let text = |k: &str| attr_get(attrs, k).map(Value::as_text).unwrap_or_default();
        let (kind, message) = (text("exception.type"), text("exception.message"));
        let key = (service.to_owned(), kind, mask(&message));
        let g = groups.entry(key).or_insert(Group {
            count: 0,
            first_ns: at,
            last_ns: at,
            message: String::new(),
            trace_id: String::new(),
            span: None,
            stacktrace: None,
        });
        g.count += 1;
        g.first_ns = g.first_ns.min(at);
        if at >= g.last_ns || g.count == 1 {
            // The example is the latest occurrence.
            g.last_ns = at;
            g.message = message;
            g.trace_id = trace_id.to_owned();
            g.span = span.map(str::to_owned);
            let trace = text("exception.stacktrace");
            g.stacktrace = (!trace.is_empty()).then_some(trace);
        }
    };
    for s in spans {
        for e in s.events.iter().filter(|e| e.name == "exception") {
            let at = if e.time_ns != 0 {
                e.time_ns
            } else {
                s.start_ns
            };
            // By when it happened, which can be long after the span began.
            if !within(at) {
                continue;
            }
            add(
                &s.resource.service,
                &e.attributes,
                at,
                &s.trace_id,
                Some(&s.name),
            );
        }
    }
    for l in logs {
        if attr_get(&l.attributes, "exception.type").is_some() {
            add(
                &l.resource.service,
                &l.attributes,
                l.effective_time(),
                &l.trace_id,
                None,
            );
        }
    }
    let mut out: Vec<(usize, u64, Json)> = groups
        .into_iter()
        .map(|((service, kind, pattern), g)| {
            // Stack traces run long; the top frames say where.
            let stack = g.stacktrace.map(|t| {
                let lines: Vec<&str> = t.lines().take(12).collect();
                lines.join("\n")
            });
            let j = json!({
                "service": service,
                "type": kind,
                "pattern": pattern,
                "count": g.count,
                "first": time_json(g.first_ns),
                "last": time_json(g.last_ns),
                "example": {
                    "message": g.message,
                    "trace_id": id_json(&g.trace_id),
                    "span": g.span,
                    "stacktrace": stack,
                },
            });
            (g.count, g.last_ns, j)
        })
        .collect();
    out.sort_by_key(|g| std::cmp::Reverse((g.0, g.1)));
    out.into_iter().map(|(_, _, j)| j).collect()
}

/// Fewest spans an operation needs before one of them can be called
/// slow for it.
const MIN_SPANS_FOR_TYPICAL: usize = 5;

/// Spans that took at least `factor` times the median of their
/// operation (service, name and kind), slowest relative to it first.
pub fn slow_spans(spans: &[Arc<SpanEntry>], factor: f64) -> Vec<Json> {
    let mut groups: BTreeMap<(&str, &str, &str), Vec<&SpanEntry>> = BTreeMap::new();
    for s in spans {
        groups
            .entry((&s.resource.service, &s.name, s.kind))
            .or_default()
            .push(s);
    }
    let mut out: Vec<(f64, Json)> = Vec::new();
    for ((service, name, kind), spans) in groups {
        if spans.len() < MIN_SPANS_FOR_TYPICAL {
            continue;
        }
        // Compared in nanoseconds: milliseconds as floats put a span
        // exactly at the factor just under it.
        let ns = |s: &SpanEntry| s.end_ns.saturating_sub(s.start_ns) as f64;
        let mut all: Vec<f64> = spans.iter().map(|s| ns(s)).collect();
        all.sort_by(f64::total_cmp);
        let typical_ns = nearest_rank(&all, 0.5);
        if typical_ns <= 0.0 {
            continue;
        }
        let typical = typical_ns / 1e6;
        for s in &spans {
            let took = ns(s) / 1e6;
            let ratio = ns(s) / typical_ns;
            if ratio < factor {
                continue;
            }
            out.push((
                ratio,
                json!({
                    "service": service,
                    "name": name,
                    "kind": kind,
                    "trace_id": s.trace_id,
                    "span_id": s.span_id,
                    "start": time_json(s.start_ns),
                    "status": s.status.as_str(),
                    "duration_ms": took,
                    "typical_ms": typical,
                    "ratio": (ratio * 10.0).round() / 10.0,
                    "of": spans.len(),
                }),
            ));
        }
    }
    out.sort_by(|a, b| b.0.total_cmp(&a.0));
    out.into_iter().map(|(_, j)| j).collect()
}

/// A JSON value as it reads in a line of text: strings without quotes,
/// null as a dash.
fn plain(v: &Json) -> String {
    match v {
        Json::String(s) => s.clone(),
        Json::Null => "-".to_owned(),
        other => other.to_string(),
    }
}

/// `/api/overview` as lines.
pub fn overview_text(o: &Json) -> String {
    let mut out = String::new();
    let list = |v: &Json| v.as_array().cloned().unwrap_or_default();
    for s in list(&o["services"]) {
        out.push_str(&format!(
            "{}: logs {} ({} errors, {} warnings), spans {} ({} errors), \
             traces {} ({} errors), metrics {} ({} points), last seen {}\n",
            plain(&s["service"]),
            s["logs"]["total"],
            s["logs"]["errors"],
            s["logs"]["warnings"],
            s["spans"]["total"],
            s["spans"]["errors"],
            s["traces"]["total"],
            s["traces"]["errors"],
            s["metrics"]["names"],
            s["metrics"]["points"],
            plain(&s["last_seen"]),
        ));
    }
    if out.is_empty() {
        out.push_str("nothing stored\n");
    }
    let logs = list(&o["recent_error_logs"]);
    if !logs.is_empty() {
        out.push_str("\nrecent error logs:\n");
    }
    for l in logs {
        out.push_str(&format!(
            "  {} {} {} {}",
            plain(&l["time"]),
            plain(&l["service"]),
            plain(&l["severity_text"]),
            plain(&l["body"]),
        ));
        if let Some(id) = l["trace_id"].as_str() {
            out.push_str(&format!(" trace={id}"));
        }
        out.push('\n');
    }
    let traces = list(&o["recent_error_traces"]);
    if !traces.is_empty() {
        out.push_str("\nrecent error traces:\n");
    }
    for t in traces {
        out.push_str(&format!(
            "  {} {} {}ms {} spans\n",
            plain(&t["trace_id"]),
            plain(&t["root_name"]),
            t["duration_ms"],
            t["span_count"],
        ));
    }
    let rejected: Vec<String> = o["rejected"]
        .as_object()
        .into_iter()
        .flatten()
        .filter(|(_, r)| r["requests"] != 0 || r["records"] != 0)
        .map(|(signal, r)| {
            format!(
                "{signal} {} requests, {} records",
                r["requests"], r["records"]
            )
        })
        .collect();
    if !rejected.is_empty() {
        out.push_str(&format!("\nrejected: {}\n", rejected.join("; ")));
    }
    if o["fault"]["mode"] != "none" {
        out.push_str(&format!("\nfault: {}\n", o["fault"]));
    }
    out.push_str(&format!("\nlast_seq {}\n", plain(&o["last_seq"])));
    out
}

/// `/api/diff` as lines.
pub fn diff_text(d: &Json) -> String {
    let r = &d["records"];
    let mut out = format!(
        "since seq {}: logs {} ({} errors), spans {} ({} errors), metric points {}\n",
        d["after_seq"],
        r["logs"],
        r["error_logs"],
        r["spans"],
        r["error_spans"],
        r["metric_points"],
    );
    let mut section = |title: &str, v: &Json, line: &dyn Fn(&Json) -> String| {
        let items = v["items"].as_array().cloned().unwrap_or_default();
        if items.is_empty() {
            return;
        }
        out.push_str(&format!("\n{title} ({}):\n", v["total"]));
        for i in &items {
            out.push_str(&format!("  {}\n", line(i)));
        }
    };
    section("new log patterns", &d["new_log_patterns"], &|p| {
        format!(
            "{} x{} {} {}",
            plain(&p["severity"]),
            p["count"],
            p["services"]
                .as_array()
                .into_iter()
                .flatten()
                .map(plain)
                .collect::<Vec<_>>()
                .join(","),
            plain(&p["pattern"])
        )
    });
    section(
        "new failing operations",
        &d["new_failing_operations"],
        &|f| {
            format!(
                "{} {} x{} trace={}",
                plain(&f["service"]),
                plain(&f["name"]),
                f["errors"],
                plain(&f["trace_id"])
            )
        },
    );
    section("new metrics", &d["new_metrics"], &|m| {
        format!("{} {}", plain(&m["service"]), plain(&m["name"]))
    });
    for (title, key) in [
        ("new services", "new_services"),
        ("quiet services", "quiet_services"),
    ] {
        let names: Vec<String> = d[key]["items"]
            .as_array()
            .into_iter()
            .flatten()
            .map(plain)
            .collect();
        if !names.is_empty() {
            out.push_str(&format!(
                "\n{title} ({}): {}\n",
                d[key]["total"],
                names.join(", ")
            ));
        }
    }
    out.push_str(&format!("\nlast_seq {}\n", plain(&d["last_seq"])));
    out
}

/// `/api/exceptions` groups as lines, each with the top of its stack.
pub fn exceptions_text(items: &[Json]) -> String {
    let mut out = String::new();
    for e in items {
        let ex = &e["example"];
        out.push_str(&format!(
            "x{} {} {}: {}\n  last {}",
            e["count"],
            plain(&e["service"]),
            plain(&e["type"]),
            plain(&ex["message"]),
            plain(&e["last"]),
        ));
        if let Some(span) = ex["span"].as_str() {
            out.push_str(&format!(" in {span}"));
        }
        if let Some(id) = ex["trace_id"].as_str() {
            out.push_str(&format!(" trace={id}"));
        }
        out.push('\n');
        for line in ex["stacktrace"].as_str().unwrap_or("").lines() {
            out.push_str(&format!("  | {}\n", line.trim_end()));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn close(a: f64, b: f64) -> bool {
        (a - b).abs() < 1e-9
    }

    #[test]
    fn quantile_interpolates_inside_bucket() {
        let buckets = [(0.0, 10.0, 10), (10.0, 20.0, 10)];
        assert!(close(quantile(&buckets, 0.5).unwrap(), 10.0));
        assert!(close(quantile(&buckets, 0.75).unwrap(), 15.0));
        assert!(close(quantile(&buckets, 1.0).unwrap(), 20.0));
        assert!(quantile(&[(0.0, 1.0, 0)], 0.5).is_none());
    }

    #[test]
    fn explicit_histogram_uses_min_and_max_for_open_buckets() {
        let h = PointData::Histogram {
            count: 4,
            sum: Some(0.0),
            min: Some(1.0),
            max: Some(50.0),
            bounds: vec![10.0, 20.0],
            counts: vec![2, 0, 2],
        };
        // Rank 4 of 4 lands at the top of (20, max].
        assert!(close(point_quantile(&h, 1.0).unwrap(), 50.0));
        // Rank 1 of 4 is halfway through (min, 10].
        assert!(close(point_quantile(&h, 0.25).unwrap(), 5.5));
    }

    #[test]
    fn explicit_histogram_without_max_falls_back_to_last_bound() {
        let h = PointData::Histogram {
            count: 2,
            sum: None,
            min: None,
            max: None,
            bounds: vec![10.0],
            counts: vec![0, 2],
        };
        assert!(close(point_quantile(&h, 0.99).unwrap(), 10.0));
    }

    #[test]
    fn exponential_histogram_buckets_are_powers_of_the_base() {
        // Scale 0 means base 2: offset 0 covers (1,2], then (2,4], (4,8].
        let h = PointData::ExpHistogram {
            count: 4,
            sum: None,
            min: None,
            max: None,
            scale: 0,
            zero_count: 0,
            zero_threshold: 0.0,
            positive: ExpBuckets {
                offset: 0,
                counts: vec![1, 1, 2],
            },
            negative: ExpBuckets::default(),
        };
        assert!(close(point_quantile(&h, 0.5).unwrap(), 4.0));
        assert!(close(point_quantile(&h, 0.75).unwrap(), 6.0));
    }

    #[test]
    fn extreme_sender_values_do_not_overflow() {
        let h = PointData::Histogram {
            count: 5,
            sum: None,
            min: None,
            max: None,
            bounds: vec![10.0, 20.0],
            counts: vec![u64::MAX, 2, 3],
        };
        assert!(close(point_quantile(&h, 0.5).unwrap(), 10.0));
        for scale in [i32::MIN, i32::MAX] {
            let h = PointData::ExpHistogram {
                count: 1,
                sum: None,
                min: None,
                max: None,
                scale,
                zero_count: 0,
                zero_threshold: 0.0,
                positive: ExpBuckets {
                    offset: i32::MAX,
                    counts: vec![u64::MAX, u64::MAX],
                },
                negative: ExpBuckets::default(),
            };
            // The value is meaningless; the point is that it returns.
            let _ = point_quantile(&h, 0.5);
        }
    }

    #[test]
    fn self_time_excludes_overlapping_children_once() {
        // Children cover 10..40 and 30..60, clipped to the parent 0..50.
        assert_eq!(self_ns(0, 50, vec![(30, 60), (10, 40)]), 10);
        assert_eq!(self_ns(0, 50, vec![]), 50);
        assert_eq!(self_ns(10, 20, vec![(0, 100)]), 0);
        // A span or a child that ends before it starts.
        assert_eq!(self_ns(20, 10, vec![(0, 100)]), 0);
        assert_eq!(self_ns(0, 50, vec![(40, 10)]), 50);
    }

    #[test]
    fn attribute_filters_parse_every_operator() {
        let set: Attrs = vec![("db".to_owned(), Value::String("orders-eu".to_owned()))];
        let check = |filter: &str| AttrFilter::parse(filter).unwrap().matches(&set);
        assert!(check("db=orders-eu"));
        assert!(!check("db=orders"));
        assert!(check("db!=orders"));
        assert!(!check("db!=orders-eu"));
        assert!(check("db^=orders"));
        assert!(!check("db^=users"));
        assert!(check("db~=^orders-(eu|us)$"));
        assert!(!check("db~=^users"));
        assert!(check("db"));
        assert!(!check("!db"));
        // An attribute that is not there.
        assert!(!check("host"));
        assert!(check("!host"));
        assert!(check("host!=a"));
        assert!(!check("host=a"));
        assert!(!check("host^=a"));
        // A value may itself contain an equals sign.
        let set: Attrs = vec![("query".to_owned(), Value::String("a=b".to_owned()))];
        assert!(AttrFilter::parse("query=a=b").unwrap().matches(&set));
        assert!(AttrFilter::parse("db~=(").is_err());
        assert!(AttrFilter::parse("=x").is_err());
    }

    #[test]
    fn times_take_an_offset() {
        let utc = time("2026-01-01T12:00:00Z").unwrap();
        assert_eq!(time("2026-01-01T13:00:00+01:00").unwrap(), utc);
        assert_eq!(time("2026-01-01T06:30:00-05:30").unwrap(), utc);
        assert_eq!(time("2026-01-01T12:00:00.000+00:00").unwrap(), utc);
        // What an unencoded `+` in a URL turns into.
        assert_eq!(time("2026-01-01T13:00:00 01:00").unwrap(), utc);
        for bad in [
            "2026-01-01T12:00:00+1:00",
            "2026-01-01T12:00:00+25:00",
            "2026-01-01T12:00:00*01:00",
            "+01:00",
            "yesterday",
        ] {
            assert!(time(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn nearest_rank_picks_an_observed_value() {
        let v = [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0];
        assert_eq!(nearest_rank(&v, 0.5), 5.0);
        assert_eq!(nearest_rank(&v, 0.95), 10.0);
        assert_eq!(nearest_rank(&v, 0.0), 1.0);
        assert_eq!(nearest_rank(&[7.0], 0.99), 7.0);
    }

    #[test]
    fn mask_replaces_what_varies() {
        assert_eq!(
            mask("order 4711 took 12.5ms for user 550e8400-e29b-41d4-a716-446655440000"),
            "order <n> took <n>ms for user <uuid>"
        );
        assert_eq!(mask("trace 4bf92f3577b34da6 failed"), "trace <hex> failed");
        // Hex letters alone are a word, and short numbers inside words go.
        assert_eq!(mask("deadbeef cafe v2"), "deadbeef cafe v<n>");
        assert_eq!(mask("no variables here"), "no variables here");
        assert_eq!(mask("at 0x1f and 0x2A"), "at <hex> and <hex>");
        assert_eq!(mask("commit a1b2c3d pushed"), "commit <hex> pushed");
        // The same pattern whatever the size of the number.
        assert_eq!(mask("took 1234567.5ms"), "took <n>ms");
        assert_eq!(mask("took 12345678.5ms"), "took <n>ms");
        // A dot before a UUID that starts with a digit.
        assert_eq!(
            mask("Service.2c2bd053-088a-444a-b65f-345aa44a9396 up"),
            "Service.<uuid> up"
        );
        // A number and a dot before a UUID, whatever the UUID starts with.
        for id in [
            "1234abcd-1234-1234-1234-123456789012",
            "2c2bd053-088a-444a-b65f-345aa44a9396",
            "abcd1234-1234-1234-1234-123456789012",
        ] {
            assert_eq!(mask(&format!("shard 3.{id} up")), "shard <n>.<uuid> up");
        }
        assert_eq!(mask("http2 to 10.0.0.12:8080"), "http<n> to <n>.<n>:<n>");
    }

    #[test]
    fn value_line_names_quantiles_as_percentiles() {
        let v = json!({
            "service": "api", "name": "latency", "unit": "ms",
            "attributes": { "route": "/orders" },
            "count": 4, "sum": 307.0,
            "quantiles": { "0.5": 12.0, "0.999": 250.0 },
            "per_second": 2.0,
        });
        assert_eq!(
            value_line(&v),
            "api latency{route=/orders} count=4 sum=307.0 p50=12.0 p99.9=250.0 ms (2.000/s)"
        );
    }

    #[test]
    fn value_line_keeps_close_quantiles_apart() {
        let v = json!({
            "service": "api", "name": "latency", "scope": "http",
            "attributes": {},
            "count": 4, "sum": 20.0,
            "quantiles": { "0.9999": 5.0, "1": 10.0 },
        });
        assert_eq!(
            value_line(&v),
            "api latency scope=http count=4 sum=20.0 p99.99=5.0 p100=10.0"
        );
    }

    #[test]
    fn bounds_compare_large_integers_exactly() {
        let bound = Bound::parse("value_max", "9007199254740992").unwrap();
        let above = json!(9_007_199_254_740_993i64);
        assert_eq!(bound.compare(&above), Some(std::cmp::Ordering::Greater));
        assert_eq!(
            Bound::parse("value_max", "1.5").unwrap().compare(&json!(1)),
            Some(std::cmp::Ordering::Less)
        );
        assert!(Bound::parse("value_max", "NaN").is_err());
        // A bound written as a float is still compared exactly.
        use std::cmp::Ordering::{Equal, Greater, Less};
        let parse = |v: &str| Bound::parse("value_max", v).unwrap();
        assert_eq!(parse("9007199254740992.0").compare(&above), Some(Greater));
        assert_eq!(parse("9.007199254740992e15").compare(&above), Some(Greater));
        // Above every i64, so it parses as a float.
        assert_eq!(
            parse("9223372036854775808").compare(&json!(i64::MAX)),
            Some(Less)
        );
        assert_eq!(parse("-1e30").compare(&json!(i64::MIN)), Some(Greater));
        assert_eq!(parse("2.5").compare(&json!(2)), Some(Less));
        assert_eq!(parse("-2.5").compare(&json!(-2)), Some(Greater));
        assert_eq!(parse("1e3").compare(&json!(1000)), Some(Equal));
        // An integer bound against a float value.
        assert_eq!(parse("2").compare(&json!(2.5)), Some(Greater));
        assert_eq!(parse("3").compare(&json!(2.5)), Some(Less));
    }

    #[test]
    fn unknown_parameter_is_rejected() {
        let err = Params::parse(vec![("servce".into(), "a".into())], &["service"]).unwrap_err();
        assert!(err.contains("unknown parameter 'servce'"), "{err}");
    }

    #[test]
    fn severity_accepts_names_and_numbers() {
        let p = Params::parse(vec![("severity".into(), "warn".into())], &["severity"]).unwrap();
        assert_eq!(p.severity, Some(13));
        let p = Params::parse(vec![("severity".into(), "17".into())], &["severity"]).unwrap();
        assert_eq!(p.severity, Some(17));
    }
}
