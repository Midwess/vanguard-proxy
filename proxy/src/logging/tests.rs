use super::{ProcessLog, timestamp};
use log::{Level, Log, Record, kv::Value};
use std::{
    io::{self, Write},
    sync::{Arc, Mutex, mpsc},
    time::{Duration, Instant, UNIX_EPOCH},
};

/// A sink the test reads back.
#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Captured {
    fn lines(&self) -> Vec<String> {
        String::from_utf8(self.0.lock().unwrap().clone())
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect()
    }
}

impl Write for Captured {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A sink whose first write waits until the test releases it, like a stalled pipe.
struct Stalled {
    release: mpsc::Receiver<()>,
    released: bool,
    output: Captured,
}

impl Write for Stalled {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if !self.released {
            let _ = self.release.recv();
            self.released = true;
        }
        self.output.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn filter(spec: &str) -> env_logger::filter::Filter {
    env_logger::filter::Builder::new().parse(spec).build()
}

fn info(log: &ProcessLog, target: &str, message: &str) {
    log.log(
        &Record::builder()
            .level(Level::Info)
            .target(target)
            .args(format_args!("{message}"))
            .build(),
    );
}

#[test]
fn formats_records_as_logfmt_lines() {
    let output = Captured::default();
    let log = ProcessLog::start(filter("info"), Box::new(output.clone()), 64 * 1024).unwrap();
    let fields = [
        ("event", Value::from("request.complete")),
        ("status", Value::from(200u64)),
        ("note", Value::from("say \"hi\"\n")),
        ("ts", Value::from("reserved keys are dropped")),
        ("bad key", Value::from("invalid keys are dropped")),
    ];
    log.log(
        &Record::builder()
            .level(Level::Info)
            .target("vanguard_proxy::pipeline::log")
            .key_values(&fields)
            .args(format_args!("request complete"))
            .build(),
    );
    log.flush();
    let lines = output.lines();
    assert_eq!(lines.len(), 1, "{lines:?}");
    let (ts, rest) = lines[0].split_once(' ').unwrap();
    assert!(
        ts.starts_with("ts=\"") && ts.ends_with("Z\"") && ts.len() == 29,
        "{ts}"
    );
    assert_eq!(
        rest,
        r#"level=info target="vanguard_proxy::pipeline::log" event="request.complete" status=200 note="say \"hi\"\n" msg="request complete""#
    );
}

#[test]
fn timestamps_are_utc_rfc3339_with_milliseconds() {
    let at = |millis| timestamp(UNIX_EPOCH + Duration::from_millis(millis)).to_string();
    assert_eq!(at(0), "1970-01-01T00:00:00.000Z");
    assert_eq!(at(1_709_251_199_999), "2024-02-29T23:59:59.999Z");
    assert_eq!(at(1_797_331_141_003), "2026-12-15T10:39:01.003Z");
}

#[test]
fn applies_the_rust_log_filter() {
    let output = Captured::default();
    let log = ProcessLog::start(
        filter("warn,vanguard_proxy::pipeline=info"),
        Box::new(output.clone()),
        64 * 1024,
    )
    .unwrap();
    info(&log, "vanguard_proxy::pipeline::log", "kept");
    info(&log, "vanguard_proxy::upstream", "filtered out");
    log.flush();
    let lines = output.lines();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].ends_with(r#"msg="kept""#), "{lines:?}");
}

#[test]
fn a_stalled_sink_never_blocks_logging_and_drops_beyond_the_bound() {
    let (release, stalled) = mpsc::channel();
    let output = Captured::default();
    let limit = 4 * 1024;
    let log = ProcessLog::start(
        filter("info"),
        Box::new(Stalled {
            release: stalled,
            released: false,
            output: output.clone(),
        }),
        limit,
    )
    .unwrap();
    let started = Instant::now();
    for _ in 0..2_000 {
        info(&log, "vanguard_proxy::test", "filler");
        assert!(log.queued_bytes() <= limit, "{} queued", log.queued_bytes());
    }
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "logging blocked"
    );
    let dropped = log.dropped();
    assert!(dropped > 0, "nothing was dropped");

    release.send(()).unwrap();
    log.flush();
    let lines = output.lines();
    let written = lines.iter().filter(|line| line.contains("filler")).count();
    assert_eq!(written as u64 + dropped, 2_000);
    // Each report counts the drops since the previous one.
    let reported: u64 = lines
        .iter()
        .filter(|line| line.contains(r#"event="log.records_dropped""#))
        .map(|line| {
            let (_, count) = line.split_once(" dropped=").unwrap();
            count.split(' ').next().unwrap().parse::<u64>().unwrap()
        })
        .sum();
    assert_eq!(reported, dropped, "{lines:?}");
    assert_eq!(log.queued_bytes(), 0);
}
