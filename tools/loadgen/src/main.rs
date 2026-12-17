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
use rustls::{
    ClientConfig, RootCertStore,
    pki_types::{CertificateDer, ServerName, pem::PemObject},
};
use std::sync::Arc;
use std::{
    collections::BTreeMap,
    env,
    error::Error,
    process,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    task::JoinSet,
};
use tokio_rustls::TlsConnector;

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
    /// The address to dial; the URL authority unless `--connect` overrides it.
    connect: String,
    /// Set for `https://` URLs: the trust and the SNI name from the URL host.
    tls: Option<(TlsConnector, ServerName<'static>)>,
    /// A new connection, and TLS handshake, for every HTTP/1.1 request.
    reconnect: bool,
    /// Opens `connections`, sends one request on each, then keeps them idle this long.
    hold: Option<Duration>,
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
[--duration 10] [--warmup 2] [--http2] [--body-bytes 0] [--header 'name: value']... \
[--ca CA.pem] [--connect HOST:PORT] [--reconnect] [--hold SECONDS]";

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
        connect: String::new(),
        tls: None,
        reconnect: false,
        hold: None,
    };
    let mut ca = None;
    let mut connect = None;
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
            // Fractional seconds allowed, for short bursts.
            "--duration" => {
                options.duration = value()?
                    .parse::<f64>()
                    .ok()
                    .and_then(|seconds| Duration::try_from_secs_f64(seconds).ok())
                    .ok_or("--duration takes seconds")?
            }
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
            "--ca" => ca = Some(value()?),
            "--connect" => connect = Some(value()?),
            "--reconnect" => options.reconnect = true,
            "--hold" => options.hold = Some(Duration::from_secs(number(&value()?)? as u64)),
            other => return Err(format!("unknown flag {other}")),
        }
    }
    options.uri = url
        .ok_or("--url is required")?
        .parse()
        .map_err(|_| "invalid --url")?;
    let authority = options
        .uri
        .authority()
        .ok_or("--url must be absolute")?
        .clone();
    options.connect = connect.unwrap_or_else(|| authority.as_str().to_owned());
    match options.uri.scheme_str() {
        Some("http") => {}
        Some("https") => {
            let ca = ca.ok_or("https:// URLs need --ca with the server's CA certificate")?;
            let mut roots = RootCertStore::empty();
            for certificate in CertificateDer::pem_file_iter(&ca).map_err(|e| e.to_string())? {
                roots
                    .add(certificate.map_err(|e| e.to_string())?)
                    .map_err(|e| e.to_string())?;
            }
            let mut config = ClientConfig::builder_with_provider(ring_provider())
                .with_safe_default_protocol_versions()
                .map_err(|e| e.to_string())?
                .with_root_certificates(roots)
                .with_no_client_auth();
            let alpn: &[u8] = if options.http2 { b"h2" } else { b"http/1.1" };
            config.alpn_protocols = vec![alpn.to_vec()];
            let name = ServerName::try_from(authority.host().to_owned())
                .map_err(|_| "the URL host is not a valid TLS name")?;
            options.tls = Some((TlsConnector::from(Arc::new(config)), name));
        }
        _ => return Err("--url must be an http:// or https:// URL".into()),
    }
    if options.reconnect && options.http2 {
        return Err("--reconnect works with HTTP/1.1 only".into());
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
    if let Some(hold) = options.hold {
        return hold_idle(&options, hold).await;
    }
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

/// Idle keep-alive connections: each sends one request and reads the whole response, then
/// stays open without traffic. Prints `held=N` once every connection has answered, so a
/// script can sample the server's memory, and closes them all after `hold`.
async fn hold_idle(options: &Options, hold: Duration) -> Result<(), BoxError> {
    use std::io::Write;
    let request = RequestTemplate::new(options);
    // The senders keep their connections open until dropped.
    let (mut h1_open, mut h2_open) = (Vec::new(), Vec::new());
    let mut statuses = BTreeMap::<u16, u64>::new();
    for _ in 0..options.connections {
        let io = TokioIo::new(open_stream(options).await?);
        let status = if options.http2 {
            let (mut sender, connection) = http2::handshake(TokioExecutor::new(), io).await?;
            tokio::spawn(connection);
            let status = request.send_h2(&mut sender).await?;
            h2_open.push(sender);
            status
        } else {
            let (mut sender, connection) = http1::handshake(io).await?;
            tokio::spawn(connection);
            let status = request.send_h1(&mut sender).await?;
            h1_open.push(sender);
            status
        };
        *statuses.entry(status.as_u16()).or_default() += 1;
    }
    let statuses: Vec<String> = statuses.iter().map(|(s, n)| format!("{s}={n}")).collect();
    let held = h1_open.len() + h2_open.len();
    println!("held={held} statuses {}", statuses.join(" "));
    std::io::stdout().flush()?;
    tokio::time::sleep(hold).await;
    drop((h1_open, h2_open));
    Ok(())
}

/// `ring`, like the gateway, offering X25519 first but listing P-256 and P-384 too, the
/// way OpenSSL and browser clients do.
#[allow(deprecated)]
fn ring_provider() -> Arc<rustls::crypto::CryptoProvider> {
    use rustls::crypto::ring::{default_provider, kx_group};
    Arc::new(rustls::crypto::CryptoProvider {
        kx_groups: vec![kx_group::X25519, kx_group::SECP256R1, kx_group::SECP384R1],
        ..default_provider()
    })
}

/// A plain or TLS client connection.
trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

async fn open_stream(options: &Options) -> Result<Box<dyn Stream>, BoxError> {
    let stream = TcpStream::connect(&options.connect).await?;
    stream.set_nodelay(true)?;
    Ok(match &options.tls {
        Some((connector, name)) => Box::new(connector.connect(name.clone(), stream).await?),
        None => Box::new(stream),
    })
}

/// Opens one connection (reopening after failures) and keeps `streams` requests in flight.
async fn drive_connection(
    options: &Options,
    record_from: Instant,
    deadline: Instant,
) -> Result<Samples, BoxError> {
    let mut samples = Samples::default();
    while Instant::now() < deadline {
        // With `--reconnect`, connecting and the TLS handshake count in the latency.
        let opened = Instant::now();
        let stream = match open_stream(options).await {
            Ok(stream) => stream,
            Err(_) => {
                samples.errors += 1;
                tokio::time::sleep(Duration::from_millis(10)).await;
                continue;
            }
        };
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
                let sent = if options.reconnect {
                    opened
                } else {
                    Instant::now()
                };
                let outcome = request.send_h1(&mut sender).await;
                let failed = outcome.is_err();
                samples.record(outcome, sent, record_from, deadline);
                if failed || options.reconnect {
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

/// `vanguard-loadgen serve --listen ADDR [--body-bytes N] [--delay-ms N] [--close]`: a
/// fixed-response upstream for measurements, speaking HTTP/1.1 and h2c on one port until
/// killed. A connection that starts with a PROXY protocol v2 header (Vanguard's connection
/// hello) has it skipped, unverified, so one upstream serves builds with and without it.
/// `--close` answers HTTP/1.1 with `Connection: close`, so every request needs a new
/// connection. Every second it prints `accepted=N hellos=M` when either changed.
async fn serve(mut args: impl Iterator<Item = String>) -> Result<(), BoxError> {
    use std::sync::atomic::{AtomicU64, Ordering};
    let mut listen: std::net::SocketAddr = "127.0.0.1:19000".parse()?;
    let mut body = Bytes::from_static(b"ok");
    // Holds each response back, as a slow upstream does.
    let mut delay = Duration::ZERO;
    let mut close = false;
    while let Some(flag) = args.next() {
        if flag == "--close" {
            close = true;
            continue;
        }
        let value = args.next().ok_or_else(|| format!("{flag} needs a value"))?;
        match flag.as_str() {
            "--listen" => listen = value.parse()?,
            "--body-bytes" => body = Bytes::from(vec![b'x'; value.parse()?]),
            "--delay-ms" => delay = Duration::from_millis(value.parse()?),
            other => return Err(format!("unknown flag {other}").into()),
        }
    }
    let listener = tokio::net::TcpListener::bind(listen).await?;
    println!("serving on {}", listener.local_addr()?);
    static ACCEPTED: AtomicU64 = AtomicU64::new(0);
    static HELLOS: AtomicU64 = AtomicU64::new(0);
    tokio::spawn(async {
        let mut printed = (0, 0);
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let now = (
                ACCEPTED.load(Ordering::Relaxed),
                HELLOS.load(Ordering::Relaxed),
            );
            if now != printed {
                println!("accepted={} hellos={}", now.0, now.1);
                printed = now;
            }
        }
    });
    loop {
        let (mut stream, _) = listener.accept().await?;
        ACCEPTED.fetch_add(1, Ordering::Relaxed);
        stream.set_nodelay(true)?;
        let body = body.clone();
        tokio::spawn(async move {
            match skip_proxy_header(&mut stream).await {
                Ok(true) => {
                    HELLOS.fetch_add(1, Ordering::Relaxed);
                }
                Ok(false) => {}
                Err(_) => return,
            }
            let service =
                hyper::service::service_fn(move |request: Request<hyper::body::Incoming>| {
                    let body = body.clone();
                    async move {
                        // Drain the request so uploads are measured end to end.
                        let _ = request.into_body().collect().await;
                        if !delay.is_zero() {
                            tokio::time::sleep(delay).await;
                        }
                        let mut response = hyper::Response::new(Full::new(body));
                        if close {
                            response.headers_mut().insert(
                                hyper::header::CONNECTION,
                                hyper::header::HeaderValue::from_static("close"),
                            );
                        }
                        Ok::<_, std::convert::Infallible>(response)
                    }
                });
            let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(stream), service)
                .await;
        });
    }
}

/// Reads past a PROXY protocol v2 header at the start of `stream`, if there is one.
async fn skip_proxy_header(stream: &mut tokio::net::TcpStream) -> std::io::Result<bool> {
    use tokio::io::AsyncReadExt;
    const SIGNATURE: &[u8; 12] = b"\r\n\r\n\0\r\nQUIT\n";
    let mut header = [0; 16];
    // Peek until 16 bytes are there or the peer has sent less and waits (a client that
    // speaks first with a short request never gets here: HTTP requests are longer).
    loop {
        let seen = stream.peek(&mut header).await?;
        if seen == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        if header[..seen.min(12)] != SIGNATURE[..seen.min(12)] {
            return Ok(false);
        }
        if seen >= 16 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let length = usize::from(u16::from_be_bytes([header[14], header[15]]));
    let mut preamble = vec![0; 16 + length];
    stream.read_exact(&mut preamble).await?;
    Ok(true)
}
