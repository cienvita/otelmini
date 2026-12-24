//! Optional copy of everything received, as JSON Lines files that can be
//! read with grep, jq and tail and that outlive the process.

use serde_json::Value as Json;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stream {
    Logs,
    Spans,
    Metrics,
    Rejected,
}

impl Stream {
    const ALL: [Stream; 4] = [
        Stream::Logs,
        Stream::Spans,
        Stream::Metrics,
        Stream::Rejected,
    ];

    pub fn file_name(self) -> &'static str {
        match self {
            Stream::Logs => "logs.jsonl",
            Stream::Spans => "spans.jsonl",
            Stream::Metrics => "metrics.jsonl",
            Stream::Rejected => "rejected.jsonl",
        }
    }
}

struct Sink {
    path: PathBuf,
    file: Option<File>,
    size: u64,
    /// Set after a failed write, so a full disk logs once and not once
    /// per record.
    failed: bool,
}

impl Sink {
    fn open(path: PathBuf) -> std::io::Result<Sink> {
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        let size = file.metadata()?.len();
        Ok(Sink {
            path,
            file: Some(file),
            size,
            failed: false,
        })
    }

    fn rotated(&self) -> PathBuf {
        let mut name = self.path.clone().into_os_string();
        name.push(".1");
        PathBuf::from(name)
    }

    fn reopen(&mut self, truncate: bool) -> std::io::Result<()> {
        // Close before renaming or truncating; Windows needs that.
        self.file = None;
        if truncate {
            match fs::remove_file(self.rotated()) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
                _ => {}
            }
            File::create(&self.path)?;
        } else {
            fs::rename(&self.path, self.rotated())?;
        }
        *self = Sink::open(self.path.clone())?;
        Ok(())
    }

    fn append(&mut self, lines: &str, max_bytes: u64) -> std::io::Result<()> {
        if self.size > 0 && self.size + lines.len() as u64 > max_bytes {
            self.reopen(false)?;
        }
        let file = match &mut self.file {
            Some(f) => f,
            None => {
                *self = Sink::open(self.path.clone())?;
                self.file.as_mut().expect("just opened")
            }
        };
        file.write_all(lines.as_bytes())?;
        self.size += lines.len() as u64;
        Ok(())
    }
}

pub struct Jsonl {
    dir: PathBuf,
    /// A file is renamed to `<name>.1` before it would pass this size, so
    /// a stream takes at most about twice this on disk.
    max_bytes: u64,
    sinks: Mutex<Vec<Sink>>,
}

impl Jsonl {
    /// Opens the four files in `dir` for appending, creating what is
    /// missing. Existing content is kept.
    pub fn open(dir: &Path, max_bytes: u64) -> std::io::Result<Jsonl> {
        fs::create_dir_all(dir)?;
        let sinks = Stream::ALL
            .iter()
            .map(|s| Sink::open(dir.join(s.file_name())))
            .collect::<std::io::Result<Vec<_>>>()?;
        Ok(Jsonl {
            dir: dir.to_owned(),
            max_bytes: max_bytes.max(1),
            sinks: Mutex::new(sinks),
        })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    fn with_sink(
        &self,
        stream: Stream,
        what: &str,
        f: impl FnOnce(&mut Sink) -> std::io::Result<()>,
    ) {
        let mut sinks = self.sinks.lock().unwrap_or_else(|e| e.into_inner());
        let sink = &mut sinks[stream as usize];
        match f(sink) {
            Ok(()) => sink.failed = false,
            Err(e) => {
                if !sink.failed {
                    tracing::error!(
                        file = %sink.path.display(),
                        error = %e,
                        "cannot {what} jsonl file; further failures on it are not logged"
                    );
                }
                sink.failed = true;
            }
        }
    }

    /// Appends complete lines, each ending in a newline.
    pub fn append(&self, stream: Stream, lines: &str) {
        if lines.is_empty() {
            return;
        }
        let max = self.max_bytes;
        self.with_sink(stream, "write", |s| s.append(lines, max));
    }

    pub fn append_value(&self, stream: Stream, value: &Json) {
        let mut line = value.to_string();
        line.push('\n');
        self.append(stream, &line);
    }

    /// Empties every file and removes the rotated copies.
    pub fn truncate(&self) {
        for stream in Stream::ALL {
            self.with_sink(stream, "truncate", |s| s.reopen(true));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("otelmini-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn rotates_once_and_truncates() {
        let dir = temp_dir("rotate");
        let j = Jsonl::open(&dir, 10).unwrap();
        j.append(Stream::Logs, "aaaaaa\n");
        j.append(Stream::Logs, "bbbbbb\n");
        j.append(Stream::Logs, "cccccc\n");
        let read = |name: &str| fs::read_to_string(dir.join(name)).unwrap_or_default();
        assert_eq!(read("logs.jsonl"), "cccccc\n");
        assert_eq!(read("logs.jsonl.1"), "bbbbbb\n");

        j.truncate();
        assert_eq!(read("logs.jsonl"), "");
        assert!(!dir.join("logs.jsonl.1").exists());
        j.append(Stream::Logs, "d\n");
        assert_eq!(read("logs.jsonl"), "d\n");
        drop(j);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn appends_to_existing_files() {
        let dir = temp_dir("append");
        Jsonl::open(&dir, 1000)
            .unwrap()
            .append(Stream::Spans, "one\n");
        Jsonl::open(&dir, 1000)
            .unwrap()
            .append(Stream::Spans, "two\n");
        assert_eq!(
            fs::read_to_string(dir.join("spans.jsonl")).unwrap(),
            "one\ntwo\n"
        );
        fs::remove_dir_all(&dir).unwrap();
    }
}
