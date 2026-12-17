//! Accepts only connections Vanguard opened for this replica: each one must start with a
//! connection hello, a signed PROXY protocol v2 preamble, before any HTTP.
//!
//! Vanguard writes the hello as the first bytes of every connection it opens to a replica,
//! for upstream forwards and middleware callbacks alike, and signs it once with its
//! gateway-wide ed25519 key. Requests on the connection carry no signature. The hello is a
//! standard PROXY protocol v2 header
//! (<https://www.haproxy.org/download/2.9/doc/proxy-protocol.txt>) whose address block
//! holds the connection's own endpoints, Vanguard's address and port as the source and the
//! replica's as the destination, and one TLV of type [`HELLO_TLV`]:
//!
//! ```text
//! format      u8    1
//! key         u32   signing key generation
//! signed at   u64   unix seconds
//! service     u16 length, then `name@version`
//! replica     u16 length, then the replica ID
//! signature   64    ed25519 over every preamble byte before it
//! ```
//!
//! [`HelloVerifier::accept`] reads at most [`MAX_HELLO_BYTES`] within its timeout
//! ([`HELLO_TIMEOUT`] by default), and accepts the connection only when the signature
//! verifies with a published key (refetched once when the generation is unknown), the
//! service version and replica ID are this replica's, the source is the TCP peer, the
//! destination is the address the connection arrived at, and the signing time is within
//! [`HELLO_WINDOW`] of the local clock. Anything else closes the connection before a byte
//! of HTTP is read. [`serve`] does this for an Axum router; [`incoming`] does it for a
//! tonic server (feature `tonic-server`).
//!
//! What it proves and what it does not: a connection that passed came from Vanguard and
//! was meant for this replica of this service version, so every request on it went through
//! Vanguard's routing, plugins and middleware. Vanguard sets the per-request facts as plain
//! headers (`vanguard-client-ip`, `vanguard-request-id`, `vanguard-route`,
//! `vanguard-listener`) after removing any a client sent. Nothing is encrypted, and an
//! attacker on the network path who can both read and inject packets can still tamper
//! with a connection after its hello; use TLS (`https`/`grpcs` replicas) when that matters.

use crate::{
    admin::{AdminClient, Error, Registration},
    keys::{KeyRing, parse_keys, unix_now},
};
use axum::{Router, extract::Request};
use ring::signature::{ED25519, UnparsedPublicKey};
use std::{
    collections::HashSet,
    fmt,
    future::Future,
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    net::{TcpListener, TcpStream},
};
use tower::ServiceExt;

#[cfg(test)]
mod tests;

/// The twelve bytes every PROXY protocol v2 header starts with.
const PROXY_V2_SIGNATURE: [u8; 12] = *b"\r\n\r\n\0\r\nQUIT\n";
/// Version 2, command `PROXY`.
const VERSION_PROXY: u8 = 0x21;
const TCP_OVER_IPV4: u8 = 0x11;
const TCP_OVER_IPV6: u8 = 0x21;
/// The hello's TLV type, from the range PROXY protocol v2 leaves to applications.
pub const HELLO_TLV: u8 = 0xE0;
/// The TLV layout this SDK reads.
const HELLO_FORMAT: u8 = 1;
const SIGNATURE_LEN: usize = 64;
/// The most bytes a hello may take; Vanguard's longest is about 530.
pub const MAX_HELLO_BYTES: usize = 1024;
/// How long a new connection may take to deliver its hello, unless
/// [`HelloVerifier::with_timeout`] says otherwise. Vanguard sends it at once.
pub const HELLO_TIMEOUT: Duration = Duration::from_secs(3);
/// How far the hello's signing time may be from the local clock, either way.
pub const HELLO_WINDOW: Duration = Duration::from_secs(30);

/// Checks connection hellos for one replica: the services it registered and their keys.
/// Cheap to clone; clones share the keys.
#[derive(Clone)]
pub struct HelloVerifier {
    replica_id: Arc<str>,
    services: Arc<[RegisteredService]>,
    keys: Arc<KeyRing>,
    timeout: Duration,
    /// Unix seconds now; the system clock outside tests.
    now: fn() -> u64,
}

/// One registered service version this replica serves.
struct RegisteredService {
    service: String,
    version: String,
    /// `service@version`, compared with the hello's service.
    signed_service: String,
    provided_middleware: HashSet<String>,
}

impl RegisteredService {
    fn of(registration: &Registration) -> Self {
        Self {
            service: registration.service().to_owned(),
            version: registration.version.clone(),
            signed_service: format!("{}@{}", registration.service(), registration.version),
            provided_middleware: registration.provided_middleware().iter().cloned().collect(),
        }
    }
}

/// What a verified hello says about its connection. Every request served on the
/// connection carries it in its extensions.
#[derive(Clone)]
pub struct ConnectionHello(Arc<HelloFacts>);

struct HelloFacts {
    service: String,
    version: String,
    replica_id: String,
    key_generation: u32,
    signed_at: u64,
    gateway: SocketAddr,
}

impl ConnectionHello {
    /// The service the connection was opened for.
    pub fn service(&self) -> &str {
        &self.0.service
    }

    /// The service version, in its stored form, the requests are routed under.
    pub fn version(&self) -> &str {
        &self.0.version
    }

    /// This replica's ID.
    pub fn replica_id(&self) -> &str {
        &self.0.replica_id
    }

    pub fn key_generation(&self) -> u32 {
        self.0.key_generation
    }

    pub fn signed_at(&self) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(self.0.signed_at)
    }

    /// The Vanguard worker's address and port: the connection's TCP peer.
    pub fn gateway(&self) -> SocketAddr {
        self.0.gateway
    }
}

impl fmt::Debug for ConnectionHello {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectionHello")
            .field("service", &self.0.service)
            .field("version", &self.0.version)
            .field("replica_id", &self.0.replica_id)
            .field("key_generation", &self.0.key_generation)
            .field("signed_at", &self.0.signed_at)
            .field("gateway", &self.0.gateway)
            .finish()
    }
}

/// Why a connection was closed. Each variant is one check, in the order they run.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum HelloError {
    #[error("no connection hello within {0:?}")]
    Timeout(Duration),
    #[error("the connection closed before its hello")]
    Closed,
    #[error("reading the connection hello failed: {0:?}")]
    Io(io::ErrorKind),
    #[error("the connection did not start with a PROXY protocol v2 header")]
    NotProxyV2,
    #[error("the connection hello announces {0} bytes, more than {MAX_HELLO_BYTES}")]
    Oversized(usize),
    #[error("malformed connection hello: {0}")]
    Malformed(&'static str),
    #[error("connection hello format {0} is not supported")]
    UnsupportedFormat(u8),
    #[error("unknown signing key generation {0}")]
    UnknownKey(u32),
    #[error("the connection hello's signature does not verify")]
    BadSignature,
    #[error("signed at {signed_at}, more than 30 seconds from now ({now}, unix seconds)")]
    OutsideWindow { signed_at: u64, now: u64 },
    #[error("the hello names {signed}, but this replica serves {expected}")]
    WrongService { signed: String, expected: String },
    #[error("the hello names replica {signed}, but this is {expected}")]
    WrongReplica { signed: String, expected: String },
    #[error("the hello names source {signed}, but the connection comes from {peer}")]
    SourceMismatch {
        signed: SocketAddr,
        peer: SocketAddr,
    },
    #[error("the hello names destination {signed}, but the connection arrived at {local}")]
    DestinationMismatch {
        signed: SocketAddr,
        local: SocketAddr,
    },
}

impl HelloVerifier {
    /// Verifies hellos for the registration's service version and replica ID with its
    /// signing keys. `admin` is kept to refetch the keys when a hello names an unknown
    /// generation. Fails when a key is not a usable ed25519 key.
    pub fn new(admin: &AdminClient, registration: &Registration) -> Result<Self, Error> {
        let keys = parse_keys(&registration.signing_keys)?;
        Ok(Self {
            replica_id: registration.replica_id().into(),
            services: Arc::new([RegisteredService::of(registration)]),
            keys: Arc::new(KeyRing::new(admin.clone(), keys)),
            timeout: HELLO_TIMEOUT,
            now: unix_now,
        })
    }

    /// Also accepts hellos for another service this instance registered with the same
    /// replica ID, such as a middleware provider served on the same listener.
    pub fn with_registration(self, registration: &Registration) -> Result<Self, Error> {
        if registration.replica_id() != &*self.replica_id {
            return Err(Error::InvalidReplicaId(
                registration.replica_id().to_owned(),
            ));
        }
        let mut services: Vec<RegisteredService> = self
            .services
            .iter()
            .map(|registered| RegisteredService {
                service: registered.service.clone(),
                version: registered.version.clone(),
                signed_service: registered.signed_service.clone(),
                provided_middleware: registered.provided_middleware.clone(),
            })
            .collect();
        services.push(RegisteredService::of(registration));
        Ok(Self {
            services: services.into(),
            ..self
        })
    }

    /// How long a new connection may take to deliver its hello, [`HELLO_TIMEOUT`] by
    /// default.
    pub fn with_timeout(self, timeout: Duration) -> Self {
        Self { timeout, ..self }
    }

    #[cfg(test)]
    fn with_clock(self, now: fn() -> u64) -> Self {
        Self { now, ..self }
    }

    /// Reads the hello from the start of `stream` and verifies it, within the timeout.
    /// `peer` is the TCP peer and `local` the address the connection arrived at. Reads
    /// exactly the hello's bytes, so what follows is the connection's first request. The
    /// caller closes the connection on an error. For TLS, call it before the TLS handshake.
    pub async fn accept<S: AsyncRead + Unpin>(
        &self,
        stream: &mut S,
        peer: SocketAddr,
        local: SocketAddr,
    ) -> Result<ConnectionHello, HelloError> {
        tokio::time::timeout(self.timeout, async {
            let preamble = read_preamble(stream).await?;
            self.verify(&preamble, peer, local).await
        })
        .await
        .map_err(|_| HelloError::Timeout(self.timeout))?
    }

    /// Verifies one whole preamble, as read from a connection from `peer` to `local`.
    pub async fn verify(
        &self,
        preamble: &[u8],
        peer: SocketAddr,
        local: SocketAddr,
    ) -> Result<ConnectionHello, HelloError> {
        // 1. Shape.
        let hello = Parsed::parse(preamble)?;
        // 2. Key and signature: the fields below are Vanguard's from here on.
        let public_key = self
            .keys
            .key(hello.key_generation)
            .await
            .ok_or(HelloError::UnknownKey(hello.key_generation))?;
        UnparsedPublicKey::new(&ED25519, public_key)
            .verify(hello.signed, hello.signature)
            .map_err(|_| HelloError::BadSignature)?;
        // 3. Time.
        let now = (self.now)();
        if now.abs_diff(hello.signed_at) > HELLO_WINDOW.as_secs() {
            return Err(HelloError::OutsideWindow {
                signed_at: hello.signed_at,
                now,
            });
        }
        // 4. Service version.
        let Some(registered) = self
            .services
            .iter()
            .find(|registered| registered.signed_service == hello.service)
        else {
            return Err(HelloError::WrongService {
                signed: hello.service.to_owned(),
                expected: self.expected_services(),
            });
        };
        // 5. Replica.
        if hello.replica != &*self.replica_id {
            return Err(HelloError::WrongReplica {
                signed: hello.replica.to_owned(),
                expected: self.replica_id.to_string(),
            });
        }
        // 6. The connection's own endpoints.
        if canonical(hello.source) != canonical(peer) {
            return Err(HelloError::SourceMismatch {
                signed: hello.source,
                peer,
            });
        }
        if canonical(hello.destination) != canonical(local) {
            return Err(HelloError::DestinationMismatch {
                signed: hello.destination,
                local,
            });
        }
        Ok(ConnectionHello(Arc::new(HelloFacts {
            service: registered.service.clone(),
            version: registered.version.clone(),
            replica_id: self.replica_id.to_string(),
            key_generation: hello.key_generation,
            signed_at: hello.signed_at,
            gateway: peer,
        })))
    }

    /// Whether the hello's service provides the named middleware `name`.
    pub(crate) fn provides(&self, hello: &ConnectionHello, name: &str) -> bool {
        self.services.iter().any(|registered| {
            registered.service == hello.service()
                && registered.version == hello.version()
                && registered.provided_middleware.contains(name)
        })
    }

    fn expected_services(&self) -> String {
        self.services
            .iter()
            .map(|registered| registered.signed_service.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// Accepts one TCP connection: reads and verifies its hello, logging a refusal.
    async fn admit(&self, stream: &mut TcpStream, peer: SocketAddr) -> Option<ConnectionHello> {
        let local = match stream.local_addr() {
            Ok(local) => local,
            Err(error) => {
                log::warn!(event = "sdk.hello_rejected", peer:% = peer, error:% = error; "refused a connection: its local address is unknown");
                return None;
            }
        };
        match self.accept(stream, peer, local).await {
            Ok(hello) => Some(hello),
            Err(error) => {
                log_rejection(&error, peer);
                None
            }
        }
    }
}

/// Logs a refused connection: an error for a hello signed for another service version or
/// replica (Vanguard's routing disagrees with this replica), a debug line for a peer that
/// closed without sending anything (a TCP health probe), and a warning otherwise.
fn log_rejection(error: &HelloError, peer: SocketAddr) {
    match error {
        HelloError::Closed => {
            log::debug!(event = "sdk.hello_rejected", peer:% = peer, error:% = error; "refused a connection without a connection hello");
        }
        HelloError::WrongService { .. } | HelloError::WrongReplica { .. } => {
            log::error!(event = "sdk.hello_rejected", peer:% = peer, error:% = error; "refused a connection Vanguard opened for another service version or replica");
        }
        _ => {
            log::warn!(event = "sdk.hello_rejected", peer:% = peer, error:% = error; "refused a connection without a valid connection hello");
        }
    }
}

/// Reads the 16-byte header, then exactly the length it announces, bounded.
async fn read_preamble<S: AsyncRead + Unpin>(stream: &mut S) -> Result<Vec<u8>, HelloError> {
    let read_error = |error: io::Error| match error.kind() {
        io::ErrorKind::UnexpectedEof => HelloError::Closed,
        kind => HelloError::Io(kind),
    };
    let mut header = [0; 16];
    stream.read_exact(&mut header).await.map_err(read_error)?;
    if header[..12] != PROXY_V2_SIGNATURE {
        return Err(HelloError::NotProxyV2);
    }
    let length = usize::from(u16::from_be_bytes([header[14], header[15]]));
    if 16 + length > MAX_HELLO_BYTES {
        return Err(HelloError::Oversized(16 + length));
    }
    let mut preamble = Vec::with_capacity(16 + length);
    preamble.extend_from_slice(&header);
    preamble.resize(16 + length, 0);
    stream
        .read_exact(&mut preamble[16..])
        .await
        .map_err(read_error)?;
    Ok(preamble)
}

/// A preamble split into its fields; strings borrow the received bytes.
struct Parsed<'a> {
    source: SocketAddr,
    destination: SocketAddr,
    key_generation: u32,
    signed_at: u64,
    service: &'a str,
    replica: &'a str,
    /// Every byte before the signature.
    signed: &'a [u8],
    signature: &'a [u8],
}

impl<'a> Parsed<'a> {
    fn parse(preamble: &'a [u8]) -> Result<Self, HelloError> {
        let malformed = HelloError::Malformed;
        if preamble.len() < 16 || preamble[..12] != PROXY_V2_SIGNATURE {
            return Err(HelloError::NotProxyV2);
        }
        if preamble[12] != VERSION_PROXY {
            return Err(malformed("not version 2 with the PROXY command"));
        }
        let length = usize::from(u16::from_be_bytes([preamble[14], preamble[15]]));
        if preamble.len() != 16 + length {
            return Err(malformed("length"));
        }
        let mut reader = Reader(&preamble[16..]);
        let (source, destination) = match preamble[13] {
            TCP_OVER_IPV4 => {
                let source = Ipv4Addr::from(reader.array::<4>()?);
                let destination = Ipv4Addr::from(reader.array::<4>()?);
                let (source_port, destination_port) = (reader.u16()?, reader.u16()?);
                (
                    SocketAddr::new(IpAddr::V4(source), source_port),
                    SocketAddr::new(IpAddr::V4(destination), destination_port),
                )
            }
            TCP_OVER_IPV6 => {
                let source = Ipv6Addr::from(reader.array::<16>()?);
                let destination = Ipv6Addr::from(reader.array::<16>()?);
                let (source_port, destination_port) = (reader.u16()?, reader.u16()?);
                (
                    SocketAddr::new(IpAddr::V6(source), source_port),
                    SocketAddr::new(IpAddr::V6(destination), destination_port),
                )
            }
            _ => return Err(malformed("not TCP over IPv4 or IPv6")),
        };
        // Exactly one TLV, the hello, running to the end: nothing unsigned follows it.
        if reader.u8()? != HELLO_TLV {
            return Err(malformed("the first TLV is not the hello"));
        }
        if usize::from(reader.u16()?) != reader.0.len() {
            return Err(malformed("the hello TLV does not end the header"));
        }
        let format = reader.u8()?;
        if format != HELLO_FORMAT {
            return Err(HelloError::UnsupportedFormat(format));
        }
        let key_generation = u32::from_be_bytes(reader.array::<4>()?);
        let signed_at = u64::from_be_bytes(reader.array::<8>()?);
        let service = reader.text()?;
        let replica = reader.text()?;
        if reader.0.len() != SIGNATURE_LEN {
            return Err(malformed("signature"));
        }
        let (signed, signature) = preamble.split_at(preamble.len() - SIGNATURE_LEN);
        Ok(Self {
            source,
            destination,
            key_generation,
            signed_at,
            service,
            replica,
            signed,
            signature,
        })
    }
}

/// Reads big-endian fields from the front of a slice.
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, length: usize) -> Result<&'a [u8], HelloError> {
        if self.0.len() < length {
            return Err(HelloError::Malformed("truncated"));
        }
        let (taken, rest) = self.0.split_at(length);
        self.0 = rest;
        Ok(taken)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], HelloError> {
        Ok(self.take(N)?.try_into().expect("took N bytes"))
    }

    fn u8(&mut self) -> Result<u8, HelloError> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16, HelloError> {
        Ok(u16::from_be_bytes(self.array::<2>()?))
    }

    /// A `u16` length, then that many visible ASCII bytes.
    fn text(&mut self) -> Result<&'a str, HelloError> {
        let length = usize::from(self.u16()?);
        let bytes = self.take(length)?;
        if bytes.is_empty() || !bytes.iter().all(u8::is_ascii_graphic) {
            return Err(HelloError::Malformed("not visible ASCII"));
        }
        Ok(std::str::from_utf8(bytes).expect("ASCII"))
    }
}

/// IPv4-mapped IPv6 addresses as IPv4, so a dual-stack listener compares equal.
fn canonical(address: SocketAddr) -> SocketAddr {
    SocketAddr::new(address.ip().to_canonical(), address.port())
}

/// Serves `router` on `listener` to Vanguard only: every connection's hello is checked
/// with `verifier` before any HTTP is read, and a connection without a valid one is
/// closed. Speaks HTTP/1.1 and HTTP/2 (h2c, for gRPC), with upgrades. Every request
/// carries the connection's [`ConnectionHello`] in its extensions. Runs until the listener
/// fails for good or the future is dropped; see [`serve_with_shutdown`].
///
/// Serve health checks that do not come through Vanguard on another listener.
pub async fn serve(listener: TcpListener, router: Router, verifier: HelloVerifier) {
    serve_with_shutdown(listener, router, verifier, std::future::pending()).await;
}

/// Like [`serve`], until `shutdown` completes: then it stops accepting, lets open
/// connections finish their requests, and returns when they have closed.
pub async fn serve_with_shutdown(
    listener: TcpListener,
    router: Router,
    verifier: HelloVerifier,
    shutdown: impl Future<Output = ()>,
) {
    use hyper_util::{
        rt::{TokioExecutor, TokioIo},
        server::{conn::auto, graceful::GracefulShutdown},
    };
    let graceful = GracefulShutdown::new();
    let mut shutdown = std::pin::pin!(shutdown);
    loop {
        let (mut stream, peer) = tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok(accepted) => accepted,
                Err(error) => {
                    // Out of file descriptors and similar: wait instead of spinning.
                    log::warn!(event = "sdk.accept_failed", error:% = error; "could not accept a connection");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            },
            () = &mut shutdown => break,
        };
        let verifier = verifier.clone();
        let router = router.clone();
        let watcher = graceful.watcher();
        tokio::spawn(async move {
            let _ = stream.set_nodelay(true);
            let Some(hello) = verifier.admit(&mut stream, peer).await else {
                return;
            };
            let service =
                hyper::service::service_fn(move |mut request: Request<hyper::body::Incoming>| {
                    request.extensions_mut().insert(hello.clone());
                    router.clone().oneshot(request)
                });
            let builder = auto::Builder::new(TokioExecutor::new());
            let connection = builder
                .serve_connection_with_upgrades(TokioIo::new(stream), service)
                .into_owned();
            if let Err(error) = watcher.watch(connection).await {
                log::debug!(event = "sdk.connection_failed", peer:% = peer, error:% = error; "a connection from Vanguard ended with an error");
            }
        });
    }
    graceful.shutdown().await;
}

/// Verified connections for `tonic::transport::Server::serve_with_incoming`: accepts
/// connections on `listener`, checks each hello with `verifier` on its own task, and yields
/// only the connections that passed. A tonic request's extensions carry the
/// [`ConnectionHello`].
#[cfg(feature = "tonic-server")]
pub fn incoming(listener: TcpListener, verifier: HelloVerifier) -> HelloIncoming {
    // A few verified connections waiting for tonic; the accept loop waits beyond that.
    let (sender, receiver) = tokio::sync::mpsc::channel(64);
    let accepting = tokio::spawn(async move {
        loop {
            let (mut stream, peer) = match listener.accept().await {
                Ok(accepted) => accepted,
                Err(error) => {
                    log::warn!(event = "sdk.accept_failed", error:% = error; "could not accept a connection");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            };
            let verifier = verifier.clone();
            let verified = sender.clone();
            tokio::spawn(async move {
                let _ = stream.set_nodelay(true);
                if let Some(hello) = verifier.admit(&mut stream, peer).await {
                    let _ = verified.send(HelloStream { stream, hello }).await;
                }
            });
            if sender.is_closed() {
                return;
            }
        }
    });
    HelloIncoming {
        receiver,
        accepting,
    }
}

/// The stream [`incoming`] returns. Dropping it stops accepting.
#[cfg(feature = "tonic-server")]
pub struct HelloIncoming {
    receiver: tokio::sync::mpsc::Receiver<HelloStream>,
    accepting: tokio::task::JoinHandle<()>,
}

#[cfg(feature = "tonic-server")]
impl Drop for HelloIncoming {
    fn drop(&mut self) {
        self.accepting.abort();
    }
}

#[cfg(feature = "tonic-server")]
impl futures_core::Stream for HelloIncoming {
    type Item = Result<HelloStream, std::convert::Infallible>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.receiver.poll_recv(context).map(|next| next.map(Ok))
    }
}

/// A TCP connection whose hello passed, with the hello.
#[cfg(feature = "tonic-server")]
pub struct HelloStream {
    stream: TcpStream,
    hello: ConnectionHello,
}

#[cfg(feature = "tonic-server")]
impl HelloStream {
    pub fn hello(&self) -> &ConnectionHello {
        &self.hello
    }
}

#[cfg(feature = "tonic-server")]
impl tonic::transport::server::Connected for HelloStream {
    type ConnectInfo = ConnectionHello;

    fn connect_info(&self) -> ConnectionHello {
        self.hello.clone()
    }
}

#[cfg(feature = "tonic-server")]
impl AsyncRead for HelloStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
        buffer: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.stream).poll_read(context, buffer)
    }
}

#[cfg(feature = "tonic-server")]
impl tokio::io::AsyncWrite for HelloStream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
        bytes: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        std::pin::Pin::new(&mut self.stream).poll_write(context, bytes)
    }

    fn poll_write_vectored(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
        buffers: &[io::IoSlice<'_>],
    ) -> std::task::Poll<io::Result<usize>> {
        std::pin::Pin::new(&mut self.stream).poll_write_vectored(context, buffers)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.stream).poll_flush(context)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.stream).poll_shutdown(context)
    }
}
