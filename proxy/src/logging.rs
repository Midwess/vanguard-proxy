//! The process logger: logfmt lines written by a dedicated thread behind a queue bounded
//! in bytes, so a stalled log sink never blocks a gateway worker.
//!
//! Records are formatted on the calling thread, in the line format of Hero's logger
//! (`ts`, `level`, `target`, the record's fields, then `msg`). When the queue is full a
//! record is dropped and counted; the writer reports the count as `log.records_dropped`
//! once the sink takes writes again. `RUST_LOG` selects records as it does for
//! `env_logger`, with `info` as the default.

use crate::calendar::civil_from_days;
use env_logger::filter::{Builder, Filter};
use log::{Level, LevelFilter, Log, Metadata, Record, kv};
use std::{
    env, fmt,
    io::{self, BufWriter, Write},
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

/// Formatted bytes that may wait for the sink: about 2,500 completion records.
const QUEUE_LIMIT: usize = 1024 * 1024;
/// Bytes the writer collects from the queue before one write to the sink.
const BATCH_BYTES: usize = 64 * 1024;
/// How long `flush` waits for queued records at shutdown.
const FLUSH_WAIT: Duration = Duration::from_secs(2);
/// An idle writer wakes this often to report drops that no later record followed.
const REPORT_INTERVAL: Duration = Duration::from_millis(500);

/// Installs the process logger, writing to standard error.
pub fn setup() -> io::Result<()> {
    let spec = env::var("RUST_LOG").unwrap_or_else(|_| "info".into());
    let filter = Builder::new()
        .parse(&spec)
        // Database drivers log every statement at `info`.
        .filter_module("sqlx::query", LevelFilter::Off)
        .build();
    let level = filter.filter();
    let logger = ProcessLog::start(filter, Box::new(io::stderr()), QUEUE_LIMIT)?;
    log::set_logger(Box::leak(Box::new(logger)))
        .map_err(|_| io::Error::other("a logger is already installed"))?;
    log::set_max_level(level);
    Ok(())
}

pub struct ProcessLog {
    filter: Filter,
    queue: mpsc::Sender<Vec<u8>>,
    counters: Arc<Counters>,
    limit: usize,
}

#[derive(Default)]
struct Counters {
    /// Bytes formatted but not yet written to the sink, including the batch being written.
    queued: AtomicUsize,
    /// Records dropped since start, and since the writer last reported them.
    dropped: AtomicU64,
    unreported: AtomicU64,
}

impl ProcessLog {
    /// Starts the writer thread for `sink`; at most `limit` formatted bytes wait for it.
    pub fn start(filter: Filter, sink: Box<dyn Write + Send>, limit: usize) -> io::Result<Self> {
        let (queue, records) = mpsc::channel();
        let counters = Arc::new(Counters::default());
        let writer = Arc::clone(&counters);
        thread::Builder::new()
            .name("vanguard-log".into())
            .spawn(move || write_records(&records, sink, &writer))?;
        Ok(Self {
            filter,
            queue,
            counters,
            limit,
        })
    }

    pub fn queued_bytes(&self) -> usize {
        self.counters.queued.load(Ordering::Relaxed)
    }

    /// Records dropped because the queue was full, since start.
    #[cfg(test)]
    pub fn dropped(&self) -> u64 {
        self.counters.dropped.load(Ordering::Relaxed)
    }

    /// Queues one formatted line, or drops it when the queue has no room.
    fn enqueue(&self, line: Vec<u8>) {
        let size = line.len();
        let reserved = self
            .counters
            .queued
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |queued| {
                queued
                    .checked_add(size)
                    .filter(|total| *total <= self.limit)
            })
            .is_ok();
        if reserved && self.queue.send(line).is_ok() {
            return;
        }
        if reserved {
            // The writer thread is gone; nothing will release the reservation.
            self.counters.queued.fetch_sub(size, Ordering::Relaxed);
        }
        self.counters.dropped.fetch_add(1, Ordering::Relaxed);
        self.counters.unreported.fetch_add(1, Ordering::Relaxed);
    }
}

impl Log for ProcessLog {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        self.filter.enabled(metadata)
    }

    fn log(&self, record: &Record<'_>) {
        if !self.filter.matches(record) {
            return;
        }
        let mut line = Vec::with_capacity(256);
        if write_line(&mut line, SystemTime::now(), record).is_ok() {
            self.enqueue(line);
        }
    }

    /// Waits, for a bounded time, until queued records and drop reports reach the sink.
    fn flush(&self) {
        let deadline = Instant::now() + FLUSH_WAIT;
        let pending =
            || self.queued_bytes() > 0 || self.counters.unreported.load(Ordering::Relaxed) > 0;
        while pending() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }
    }
}

/// Writes queued lines in batches until every sender is gone.
fn write_records(
    records: &mpsc::Receiver<Vec<u8>>,
    sink: Box<dyn Write + Send>,
    counters: &Counters,
) {
    let mut output = BufWriter::with_capacity(BATCH_BYTES, sink);
    loop {
        let mut batch = 0;
        match records.recv_timeout(REPORT_INTERVAL) {
            Ok(first) => {
                batch += first.len();
                // Write errors have nowhere to be reported; the lines are lost either way.
                let _ = output.write_all(&first);
                while batch < BATCH_BYTES {
                    let Ok(line) = records.try_recv() else {
                        break;
                    };
                    batch += line.len();
                    let _ = output.write_all(&line);
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
        let dropped = counters.unreported.load(Ordering::Relaxed);
        if dropped > 0 {
            let _ = write_dropped(&mut output, dropped);
        }
        if batch > 0 || dropped > 0 {
            let _ = output.flush();
        }
        // Released only once written, so `flush` waits for these lines and the report.
        counters.unreported.fetch_sub(dropped, Ordering::Relaxed);
        counters.queued.fetch_sub(batch, Ordering::Relaxed);
    }
}

fn write_dropped(output: &mut impl Write, dropped: u64) -> io::Result<()> {
    let fields = [
        ("event", kv::Value::from("log.records_dropped")),
        ("dropped", kv::Value::from(dropped)),
    ];
    let record = Record::builder()
        .level(Level::Warn)
        .target(module_path!())
        .key_values(&fields)
        .args(format_args!(
            "log records were dropped because the log sink fell behind"
        ))
        .build();
    let mut line = Vec::with_capacity(192);
    write_line(&mut line, SystemTime::now(), &record)?;
    output.write_all(&line)
}

/// One logfmt line: quoted strings with escapes, bare numbers and booleans.
fn write_line(output: &mut Vec<u8>, now: SystemTime, record: &Record<'_>) -> io::Result<()> {
    write!(
        output,
        "ts=\"{}\" level={} target={}",
        timestamp(now),
        level_name(record.level()),
        Quoted(record.target())
    )?;
    let mut fields = Fields {
        output: &mut *output,
        error: None,
    };
    let visited = record.key_values().visit(&mut fields);
    if let Some(error) = fields.error {
        return Err(error);
    }
    visited.map_err(|error| io::Error::other(error.to_string()))?;
    writeln!(output, " msg={}", Quoted(record.args()))
}

fn level_name(level: Level) -> &'static str {
    match level {
        Level::Error => "error",
        Level::Warn => "warn",
        Level::Info => "info",
        Level::Debug => "debug",
        Level::Trace => "trace",
    }
}

/// UTC in RFC 3339 with milliseconds, such as `2026-12-15T10:39:01.003Z`.
pub(crate) fn timestamp(at: SystemTime) -> impl fmt::Display {
    let since_epoch = at.duration_since(UNIX_EPOCH).unwrap_or_default();
    let seconds = since_epoch.as_secs();
    let (year, month, day) = civil_from_days((seconds / 86_400) as i64);
    let of_day = seconds % 86_400;
    Timestamp {
        year,
        month,
        day,
        hour: of_day / 3_600,
        minute: of_day % 3_600 / 60,
        second: of_day % 60,
        millis: since_epoch.subsec_millis(),
    }
}

struct Timestamp {
    year: i64,
    month: u32,
    day: u32,
    hour: u64,
    minute: u64,
    second: u64,
    millis: u32,
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
            self.year, self.month, self.day, self.hour, self.minute, self.second, self.millis
        )
    }
}

struct Fields<'a> {
    output: &'a mut Vec<u8>,
    error: Option<io::Error>,
}

impl<'kvs> kv::VisitSource<'kvs> for Fields<'_> {
    fn visit_pair(&mut self, key: kv::Key<'kvs>, value: kv::Value<'kvs>) -> Result<(), kv::Error> {
        let key = key.as_str();
        if valid_key(key) {
            value.visit(Field { key, fields: self })?;
        }
        Ok(())
    }
}

struct Field<'a, 'b> {
    key: &'a str,
    fields: &'a mut Fields<'b>,
}

impl Field<'_, '_> {
    fn write(&mut self, value: impl fmt::Display) -> Result<(), kv::Error> {
        write!(self.fields.output, " {}={value}", self.key).map_err(|error| {
            self.fields.error = Some(error);
            kv::Error::msg("writing a logfmt field failed")
        })
    }
}

impl kv::VisitValue<'_> for Field<'_, '_> {
    fn visit_any(&mut self, value: kv::Value<'_>) -> Result<(), kv::Error> {
        self.write(Quoted(value))
    }

    fn visit_null(&mut self) -> Result<(), kv::Error> {
        Ok(())
    }

    fn visit_u64(&mut self, value: u64) -> Result<(), kv::Error> {
        self.write(value)
    }

    fn visit_i64(&mut self, value: i64) -> Result<(), kv::Error> {
        self.write(value)
    }

    fn visit_u128(&mut self, value: u128) -> Result<(), kv::Error> {
        self.write(value)
    }

    fn visit_i128(&mut self, value: i128) -> Result<(), kv::Error> {
        self.write(value)
    }

    fn visit_f64(&mut self, value: f64) -> Result<(), kv::Error> {
        self.write(value)
    }

    fn visit_bool(&mut self, value: bool) -> Result<(), kv::Error> {
        self.write(value)
    }
}

fn valid_key(key: &str) -> bool {
    !key.is_empty()
        && !matches!(key, "ts" | "level" | "target" | "msg")
        && key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
}

/// A double-quoted value with quotes, backslashes, and control characters escaped.
struct Quoted<T>(T);

impl<T: fmt::Display> fmt::Display for Quoted<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use fmt::Write as _;
        f.write_char('"')?;
        write!(Escaped(f), "{}", self.0)?;
        f.write_char('"')
    }
}

struct Escaped<'a, 'b>(&'a mut fmt::Formatter<'b>);

impl fmt::Write for Escaped<'_, '_> {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        let mut plain = 0;
        for (index, ch) in text.char_indices() {
            if !matches!(ch, '"' | '\\') && !ch.is_control() {
                continue;
            }
            self.0.write_str(&text[plain..index])?;
            match ch {
                '"' => self.0.write_str("\\\"")?,
                '\\' => self.0.write_str("\\\\")?,
                '\n' => self.0.write_str("\\n")?,
                '\r' => self.0.write_str("\\r")?,
                '\t' => self.0.write_str("\\t")?,
                _ => write!(self.0, "\\u{:04x}", ch as u32)?,
            }
            plain = index + ch.len_utf8();
        }
        self.0.write_str(&text[plain..])
    }
}

#[cfg(test)]
mod tests;
