//! Closed-loop HTTP load generator for Vanguard measurements.
//!
//! Each connection keeps `--streams` requests in flight (always one for HTTP/1.1) until the
//! duration ends. Latency covers sending the request through reading the whole response body.

use http_body_util::{BodyExt, Full};
use hyper::{
    Method, Request, StatusCode, Uri,
    body::Bytes,
    client::conn::{http1, http2},
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::{
    collections::BTreeMap,
    env,
    error::Error,
    process,
    time::{Duration, Instant},
};
use tokio::{net::TcpStream, task::JoinSet};

type BoxError = Box<dyn Error + Send + Sync>;

struct Options {
    uri: Uri,
    method: Method,
    connections: usize,
    streams: usize,
    duration: Duration,
    warmup: Duration,
    http2: bool,
    body: Bytes,
    headers: Vec<(String, String)>,
}

#[derive(Default)]
struct Samples {
    latencies_us: Vec<u32>,
    statuses: BTreeMap<u16, u64>,
    errors: u64,
}

impl Samples {
    fn merge(&mut self, other: Samples) {
        self.latencies_us.extend(other.latencies_us);
        for (status, count) in other.statuses {
            *self.statuses.entry(status).or_default() += count;
        }
        self.errors += other.errors;
    }
}

#[tokio::main]
async fn main() {
    let mut args = env::args().skip(1).peekable();
    if args.peek().map(String::as_str) == Some("serve") {
        args.next();
        if let Err(error) = serve(args).await {
            eprintln!("serve failed: {error}");
            process::exit(1);
        }
        return;
    }
    let options = match parse(args) {
        Ok(options) => options,
        Err(message) => {
            eprintln!("{message}\n\n{USAGE}");
            process::exit(2);
        }
    };
    match run(options).await {
        Ok(()) => {}
        Err(error) => {
            eprintln!("loadgen failed: {error}");
            process::exit(1);
        }
    }
}

const USAGE: &str = "usage: vanguard-loadgen --url URL [--method GET] [--connections 32] [--streams 1] \
[--duration 10] [--warmup 2] [--http2] [--body-bytes 0] [--header 'name: value']...";

fn parse(mut args: impl Iterator<Item = String>) -> Result<Options, String> {
    let mut url = None;
    let mut options = Options {
        uri: Uri::default(),
        method: Method::GET,
        connections: 32,
        streams: 1,
        duration: Duration::from_secs(10),
        warmup: Duration::from_secs(2),
        http2: false,
        body: Bytes::new(),
        headers: Vec::new(),
    };
    while let Some(flag) = args.next() {
        let mut value = || args.next().ok_or_else(|| format!("{flag} needs a value"));
        match flag.as_str() {
            "--url" => url = Some(value()?),
            "--method" => {
                options.method =
                    Method::from_bytes(value()?.as_bytes()).map_err(|e| e.to_string())?
            }
            "--connections" => options.connections = number(&value()?)?,
            "--streams" => options.streams = number(&value()?)?,
            "--duration" => options.duration = Duration::from_secs(number(&value()?)? as u64),
            "--warmup" => options.warmup = Duration::from_secs(number(&value()?)? as u64),
            "--http2" => options.http2 = true,
            "--body-bytes" => options.body = Bytes::from(vec![b'x'; number(&value()?)?]),
            "--header" => {
                let header = value()?;
                let (name, value) = header.split_once(':').ok_or("headers use 'name: value'")?;
                options
                    .headers
                    .push((name.trim().to_owned(), value.trim().to_owned()));
            }
            other => return Err(format!("unknown flag {other}")),
        }
    }
    options.uri = url
        .ok_or("--url is required")?
        .parse()
        .map_err(|_| "invalid --url")?;
    if options.uri.scheme_str() != Some("http") || options.uri.authority().is_none() {
        return Err("--url must be an absolute http:// URL".into());
    }
    if options.connections == 0 || options.streams == 0 {
        return Err("--connections and --streams must be positive".into());
    }
    if !options.http2 {
        options.streams = 1;
    }
    Ok(options)
}

fn number(value: &str) -> Result<usize, String> {
    value.parse().map_err(|_| format!("invalid number {value}"))
}

async fn run(options: Options) -> Result<(), BoxError> {
    let options = std::sync::Arc::new(options);
    let start = Instant::now();
    let record_from = start + options.warmup;
    let deadline = record_from + options.duration;

    let mut connections = JoinSet::new();
    for _ in 0..options.connections {
        let options = options.clone();
        connections.spawn(async move { drive_connection(&options, record_from, deadline).await });
    }
    let mut samples = Samples::default();
    while let Some(result) = connections.join_next().await {
        samples.merge(result??);
    }
    report(&options, &mut samples);
    Ok(())
}

/// Opens one connection (reopening after failures) and keeps `streams` requests in flight.
async fn drive_connection(
    options: &Options,
    record_from: Instant,
    deadline: Instant,
) -> Result<Samples, BoxError> {
    let mut samples = Samples::default();
    let authority = options
        .uri
        .authority()
        .expect("validated")
        .as_str()
        .to_owned();
    while Instant::now() < deadline {
        let stream = match TcpStream::connect(&authority).await {
            Ok(stream) => stream,
            Err(_) => {
                samples.errors += 1;
                tokio::time::sleep(Duration::from_millis(10)).await;
                continue;
            }
        };
        stream.set_nodelay(true)?;
        let io = TokioIo::new(stream);
        if options.http2 {
            let (sender, connection) = http2::handshake(TokioExecutor::new(), io).await?;
            tokio::spawn(connection);
            let mut streams = JoinSet::new();
            for _ in 0..options.streams {
                let mut sender = sender.clone();
                let request = RequestTemplate::new(options);
                streams.spawn(async move {
                    let mut samples = Samples::default();
                    while Instant::now() < deadline {
                        if sender.ready().await.is_err() {
                            samples.errors += 1;
                            break;
                        }
                        let sent = Instant::now();
                        let outcome = request.send_h2(&mut sender).await;
                        samples.record(outcome, sent, record_from, deadline);
                    }
                    samples
                });
            }
            while let Some(result) = streams.join_next().await {
                samples.merge(result?);
            }
        } else {
            let (mut sender, connection) = http1::handshake(io).await?;
            tokio::spawn(connection);
            let request = RequestTemplate::new(options);
            while Instant::now() < deadline {
                if sender.ready().await.is_err() {
                    samples.errors += 1;
                    break;
                }
                let sent = Instant::now();
                let outcome = request.send_h1(&mut sender).await;
                let failed = outcome.is_err();
                samples.record(outcome, sent, record_from, deadline);
                if failed {
                    break;
                }
            }
        }
    }
    Ok(samples)
}

impl Samples {
    fn record(
        &mut self,
        outcome: Result<StatusCode, BoxError>,
        sent: Instant,
        record_from: Instant,
        deadline: Instant,
    ) {
        let done = Instant::now();
        if sent < record_from || done > deadline {
            return;
        }
        match outcome {
            Ok(status) => {
                let micros = done.duration_since(sent).as_micros();
                self.latencies_us
                    .push(u32::try_from(micros).unwrap_or(u32::MAX));
                *self.statuses.entry(status.as_u16()).or_default() += 1;
            }
            Err(_) => self.errors += 1,
        }
    }
}

struct RequestTemplate {
    method: Method,
    uri: Uri,
    authority: String,
    headers: Vec<(String, String)>,
    body: Bytes,
    http2: bool,
}

impl RequestTemplate {
    fn new(options: &Options) -> Self {
        Self {
            method: options.method.clone(),
            uri: options.uri.clone(),
            authority: options.uri.authority().expect("validated").to_string(),
            headers: options.headers.clone(),
            body: options.body.clone(),
            http2: options.http2,
        }
    }

    fn build(&self) -> Result<Request<Full<Bytes>>, BoxError> {
        let uri = if self.http2 {
            self.uri.clone()
        } else {
            self.uri
                .path_and_query()
                .map_or("/", |p| p.as_str())
                .parse()?
        };
        let mut request = Request::builder().method(self.method.clone()).uri(uri);
        if !self.http2 {
            request = request.header("host", &self.authority);
        }
        for (name, value) in &self.headers {
            request = request.header(name, value);
        }
        Ok(request.body(Full::new(self.body.clone()))?)
    }

    async fn send_h1(
        &self,
        sender: &mut http1::SendRequest<Full<Bytes>>,
    ) -> Result<StatusCode, BoxError> {
        let response = sender.send_request(self.build()?).await?;
        let status = response.status();
        response.into_body().collect().await?;
        Ok(status)
    }

    async fn send_h2(
        &self,
        sender: &mut http2::SendRequest<Full<Bytes>>,
    ) -> Result<StatusCode, BoxError> {
        let response = sender.send_request(self.build()?).await?;
        let status = response.status();
        response.into_body().collect().await?;
        Ok(status)
    }
}

fn report(options: &Options, samples: &mut Samples) {
    samples.latencies_us.sort_unstable();
    let count = samples.latencies_us.len();
    let percentile = |p: f64| -> u32 {
        if count == 0 {
            return 0;
        }
        let rank = ((p / 100.0) * count as f64).ceil() as usize;
        samples.latencies_us[rank.clamp(1, count) - 1]
    };
    let seconds = options.duration.as_secs_f64();
    println!(
        "protocol={} connections={} streams={} duration_s={} requests={} errors={} rps={:.0}",
        if options.http2 { "h2c" } else { "http/1.1" },
        options.connections,
        options.streams,
        seconds,
        count,
        samples.errors,
        count as f64 / seconds,
    );
    println!(
        "latency_us p50={} p90={} p99={} p99.9={} max={}",
        percentile(50.0),
        percentile(90.0),
        percentile(99.0),
        percentile(99.9),
        samples.latencies_us.last().copied().unwrap_or(0),
    );
    let statuses: Vec<String> = samples
        .statuses
        .iter()
        .map(|(status, n)| format!("{status}={n}"))
        .collect();
    println!("statuses {}", statuses.join(" "));
}

/// `vanguard-loadgen serve --listen ADDR [--body-bytes N]`: a fixed-response upstream for
/// measurements, speaking HTTP/1.1 and h2c on one port until killed.
async fn serve(mut args: impl Iterator<Item = String>) -> Result<(), BoxError> {
    let mut listen: std::net::SocketAddr = "127.0.0.1:19000".parse()?;
    let mut body = Bytes::from_static(b"ok");
    while let Some(flag) = args.next() {
        let value = args.next().ok_or_else(|| format!("{flag} needs a value"))?;
        match flag.as_str() {
            "--listen" => listen = value.parse()?,
            "--body-bytes" => body = Bytes::from(vec![b'x'; value.parse()?]),
            other => return Err(format!("unknown flag {other}").into()),
        }
    }
    let listener = tokio::net::TcpListener::bind(listen).await?;
    println!("serving on {}", listener.local_addr()?);
    loop {
        let (stream, _) = listener.accept().await?;
        stream.set_nodelay(true)?;
        let body = body.clone();
        tokio::spawn(async move {
            let service =
                hyper::service::service_fn(move |request: Request<hyper::body::Incoming>| {
                    let body = body.clone();
                    async move {
                        // Drain the request so uploads are measured end to end.
                        let _ = request.into_body().collect().await;
                        Ok::<_, std::convert::Infallible>(hyper::Response::new(Full::new(body)))
                    }
                });
            let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(stream), service)
                .await;
        });
    }
}
