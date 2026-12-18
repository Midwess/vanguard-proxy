//! Serving Vanguard's connections: a listener that yields only connections whose
//! connection hello passed, [`serve`] for an Axum router, `incoming` for tonic, and the
//! [`RequireHello`] layer that refuses any request without a verified hello.
//!
//! [`VanguardListener`] owns the whole accept loop. Every accepted connection's hello is
//! read and verified on its own task, so a slow or hostile peer never delays the others;
//! a connection that fails gets the refusal ([`HelloError::refusal`]) and is closed inside
//! the listener, counted, and logged (at most one line a second). `accept` yields only
//! `(VerifiedStream, ConnectionHello)`, so an app built on it never touches an unverified
//! socket.

use crate::hello::{ConnectionHello, HelloError, HelloVerifier, verify_hello, write_refusal};
use axum::http;
use axum::{Router, extract::Request};
use std::{
    future::{Future, Ready, ready},
    io,
    marker::PhantomData,
    net::SocketAddr,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream, ToSocketAddrs},
    sync::{Semaphore, mpsc},
    task::JoinHandle,
};
use tower::{Layer, Service, ServiceExt, util::Either};

/// Connections whose hello is still being read, at most. Beyond this a new connection is
/// closed at once ([`HelloError::Overloaded`]).
pub const MAX_PENDING_HELLOS: usize = 1024;
/// Verified connections waiting for `accept`. When it is full, verification waits.
const VERIFIED_QUEUE: usize = 64;
/// How long a refused connection is kept open, reading and dropping what the peer still
/// sends, so it closes after the refusal with a FIN rather than a reset.
const REFUSAL_LINGER: Duration = Duration::from_millis(500);
/// The most bytes read from a refused connection while it lingers.
const REFUSAL_DRAIN_BYTES: usize = 64 * 1024;

/// A TCP listener that yields only connections whose connection hello passed.
pub struct VanguardListener {
    verified: mpsc::Receiver<VerifiedStream>,
    local_addr: SocketAddr,
    refusals: Arc<Refusals>,
    accepting: JoinHandle<()>,
}

/// An accepted connection whose hello passed, positioned at its first HTTP byte (or TLS
/// ClientHello).
pub struct VerifiedStream {
    stream: TcpStream,
    hello: ConnectionHello,
}

impl VanguardListener {
    /// Binds `addr` and starts accepting, checking every connection with `verifier`. Must
    /// run inside a Tokio runtime.
    pub async fn bind(addr: impl ToSocketAddrs, verifier: HelloVerifier) -> io::Result<Self> {
        Self::from_tokio(TcpListener::bind(addr).await?, verifier)
    }

    /// Takes over a bound standard listener (it is set non-blocking).
    pub fn from_std(listener: std::net::TcpListener, verifier: HelloVerifier) -> io::Result<Self> {
        listener.set_nonblocking(true)?;
        Self::from_tokio(TcpListener::from_std(listener)?, verifier)
    }

    /// Takes over a bound Tokio listener.
    pub fn from_tokio(listener: TcpListener, verifier: HelloVerifier) -> io::Result<Self> {
        let local_addr = listener.local_addr()?;
        let (sender, verified) = mpsc::channel(VERIFIED_QUEUE);
        let refusals = Arc::new(Refusals::new());
        let accepting = tokio::spawn(accept_loop(
            listener,
            verifier,
            sender,
            Arc::clone(&refusals),
        ));
        Ok(Self {
            verified,
            local_addr,
            refusals,
            accepting,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Connections closed because their hello was missing or invalid, since the start.
    pub fn refused(&self) -> u64 {
        self.refusals.total.load(Ordering::Relaxed)
    }

    /// The next connection whose hello passed. Fails only when the accept loop stopped.
    pub async fn accept(&mut self) -> io::Result<(VerifiedStream, ConnectionHello)> {
        let stream = self
            .verified
            .recv()
            .await
            .ok_or_else(|| io::Error::other("the accept loop stopped"))?;
        let hello = stream.hello.clone();
        Ok((stream, hello))
    }

    /// The verified connections as a stream, for `tonic::transport::Server::
    /// serve_with_incoming`. Each tonic request carries the [`ConnectionHello`] in its
    /// extensions; add `RequireHelloLayer` to the server so a request without one is
    /// refused.
    #[cfg(feature = "tonic-server")]
    pub fn incoming(self) -> HelloIncoming {
        HelloIncoming { listener: self }
    }
}

impl Drop for VanguardListener {
    fn drop(&mut self) {
        self.accepting.abort();
    }
}

async fn accept_loop(
    listener: TcpListener,
    verifier: HelloVerifier,
    sender: mpsc::Sender<VerifiedStream>,
    refusals: Arc<Refusals>,
) {
    let pending = Arc::new(Semaphore::new(MAX_PENDING_HELLOS));
    loop {
        let (mut stream, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(error) => {
                // Out of file descriptors and similar: wait instead of spinning.
                log::warn!(event = "sdk.accept_failed", error:% = error; "could not accept a connection");
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        let Ok(permit) = Arc::clone(&pending).try_acquire_owned() else {
            refusals.record(&HelloError::Overloaded, peer);
            tokio::spawn(async move {
                write_refusal(&mut stream, &HelloError::Overloaded).await;
                close_refused(stream).await;
            });
            continue;
        };
        let verifier = verifier.clone();
        let verified = sender.clone();
        let refusals = Arc::clone(&refusals);
        tokio::spawn(async move {
            let _ = stream.set_nodelay(true);
            let outcome = verify_hello(&mut stream, &verifier).await;
            drop(permit);
            match outcome {
                Ok(hello) => {
                    let _ = verified.send(VerifiedStream { stream, hello }).await;
                }
                Err(error) => {
                    refusals.record(&error, peer);
                    if error != HelloError::Closed {
                        close_refused(stream).await;
                    }
                }
            }
        });
        if sender.is_closed() {
            return;
        }
    }
}

/// Closes a connection whose refusal was written: ends the write side after the refusal,
/// then reads and drops what the peer still sends until it closes, for at most
/// [`REFUSAL_LINGER`]. Closing with unread bytes would reset the connection, and a reset
/// can overtake the refusal.
async fn close_refused(mut stream: TcpStream) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let _ = stream.shutdown().await;
    let _ = tokio::time::timeout(REFUSAL_LINGER, async {
        let mut drained = 0;
        let mut buffer = [0; 4096];
        while drained < REFUSAL_DRAIN_BYTES {
            match stream.read(&mut buffer).await {
                Ok(0) | Err(_) => break,
                Ok(read) => drained += read,
            }
        }
    })
    .await;
}

/// Counts refused connections and logs them at most once a second.
struct Refusals {
    total: AtomicU64,
    /// Refusals since the last line. Independent counters: `Relaxed`.
    unlogged: AtomicU64,
    /// Milliseconds since `epoch` of the last line.
    logged_at: AtomicU64,
    epoch: Instant,
}

impl Refusals {
    fn new() -> Self {
        Self {
            total: AtomicU64::new(0),
            unlogged: AtomicU64::new(0),
            logged_at: AtomicU64::new(0),
            epoch: Instant::now(),
        }
    }

    fn record(&self, error: &HelloError, peer: SocketAddr) {
        self.total.fetch_add(1, Ordering::Relaxed);
        // A peer that connects and closes without a byte is a TCP health probe.
        if *error == HelloError::Closed {
            log::debug!(event = "sdk.hello_rejected", peer:% = peer, error:% = error; "refused a connection without a connection hello");
            return;
        }
        let now = u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX);
        let last = self.logged_at.load(Ordering::Relaxed);
        let due = last == 0 || now.saturating_sub(last) >= 1_000;
        if !due
            || self
                .logged_at
                .compare_exchange(last, now.max(1), Ordering::Relaxed, Ordering::Relaxed)
                .is_err()
        {
            self.unlogged.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let suppressed = self.unlogged.swap(0, Ordering::Relaxed);
        match error {
            HelloError::WrongService { .. } | HelloError::WrongReplica { .. } => {
                log::error!(event = "sdk.hello_rejected", peer:% = peer, error:% = error, suppressed = suppressed; "refused a connection Vanguard opened for another service version or replica");
            }
            _ => {
                log::warn!(event = "sdk.hello_rejected", peer:% = peer, error:% = error, suppressed = suppressed; "refused a connection without a valid connection hello");
            }
        }
    }
}

impl VerifiedStream {
    pub fn hello(&self) -> &ConnectionHello {
        &self.hello
    }

    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.stream.peer_addr()
    }

    /// The TCP stream, at its first byte after the hello, for a TLS handshake.
    pub fn into_inner(self) -> (TcpStream, ConnectionHello) {
        (self.stream, self.hello)
    }
}

impl AsyncRead for VerifiedStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(context, buffer)
    }
}

impl AsyncWrite for VerifiedStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(context, bytes)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffers: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write_vectored(context, buffers)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(context)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(context)
    }
}

#[cfg(feature = "tonic-server")]
impl tonic::transport::server::Connected for VerifiedStream {
    type ConnectInfo = ConnectionHello;

    fn connect_info(&self) -> ConnectionHello {
        self.hello.clone()
    }
}

/// [`VanguardListener::incoming`]: verified connections as a stream.
#[cfg(feature = "tonic-server")]
pub struct HelloIncoming {
    listener: VanguardListener,
}

#[cfg(feature = "tonic-server")]
impl futures_core::Stream for HelloIncoming {
    type Item = io::Result<VerifiedStream>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.listener
            .verified
            .poll_recv(context)
            .map(|next| Some(next.ok_or_else(|| io::Error::other("the accept loop stopped"))))
    }
}

/// Serves `router` on the verified connections of `listener`: HTTP/1.1 and HTTP/2 (h2c,
/// for gRPC), with upgrades. Every request carries its connection's [`ConnectionHello`],
/// and the router runs behind [`RequireHello`]. Runs until the future is dropped; see
/// [`serve_with_shutdown`]. Serve health checks that do not come through Vanguard on
/// another listener.
pub async fn serve(listener: VanguardListener, router: Router) {
    serve_with_shutdown(listener, router, std::future::pending()).await;
}

/// Serves a TCP listener already bound by the application, verifying every connection
/// before handing it to the Axum router.
pub async fn serve_on(
    listener: TcpListener,
    verifier: HelloVerifier,
    router: Router,
) -> io::Result<()> {
    serve(VanguardListener::from_tokio(listener, verifier)?, router).await;
    Ok(())
}

/// Like [`serve_on`], with graceful shutdown.
pub async fn serve_on_with_shutdown(
    listener: TcpListener,
    verifier: HelloVerifier,
    router: Router,
    shutdown: impl Future<Output = ()>,
) -> io::Result<()> {
    serve_with_shutdown(
        VanguardListener::from_tokio(listener, verifier)?,
        router,
        shutdown,
    )
    .await;
    Ok(())
}

/// Like [`serve`], until `shutdown` completes: then it stops accepting, lets open
/// connections finish their requests, and returns when they have closed.
pub async fn serve_with_shutdown(
    mut listener: VanguardListener,
    router: Router,
    shutdown: impl Future<Output = ()>,
) {
    use hyper_util::{
        rt::{TokioExecutor, TokioIo},
        server::{conn::auto, graceful::GracefulShutdown},
    };
    let guarded = RequireHello::new(router);
    let graceful = GracefulShutdown::new();
    let mut shutdown = std::pin::pin!(shutdown);
    loop {
        let (stream, hello) = tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok(accepted) => accepted,
                Err(error) => {
                    log::error!(event = "sdk.accept_failed", error:% = error; "the listener stopped accepting");
                    break;
                }
            },
            () = &mut shutdown => break,
        };
        let peer = stream.peer_addr().ok();
        let guarded = guarded.clone();
        let watcher = graceful.watcher();
        tokio::spawn(async move {
            let service =
                hyper::service::service_fn(move |mut request: Request<hyper::body::Incoming>| {
                    request.extensions_mut().insert(hello.clone());
                    guarded.clone().oneshot(request)
                });
            let builder = auto::Builder::new(TokioExecutor::new());
            let connection = builder
                .serve_connection_with_upgrades(TokioIo::new(stream), service)
                .into_owned();
            if let Err(error) = watcher.watch(connection).await {
                log::debug!(event = "sdk.connection_failed", peer:? = peer, error:% = error; "a connection from Vanguard ended with an error");
            }
        });
    }
    drop(listener);
    graceful.shutdown().await;
}

/// Answers `403` with an empty body to any request without a [`ConnectionHello`]
/// extension, so a router mounted on a plain listener by mistake fails closed. [`serve`]
/// applies it; add [`RequireHelloLayer`] to a tonic server.
#[derive(Clone, Debug)]
pub struct RequireHello<S> {
    inner: S,
}

impl<S> RequireHello<S> {
    pub fn new(inner: S) -> Self {
        Self { inner }
    }
}

/// The [`Layer`] for [`RequireHello`].
#[derive(Clone, Copy, Debug, Default)]
pub struct RequireHelloLayer;

impl<S> Layer<S> for RequireHelloLayer {
    type Service = RequireHello<S>;

    fn layer(&self, inner: S) -> RequireHello<S> {
        RequireHello::new(inner)
    }
}

impl<S, ReqBody, ResBody> Service<http::Request<ReqBody>> for RequireHello<S>
where
    S: Service<http::Request<ReqBody>, Response = http::Response<ResBody>>,
    ResBody: Default,
{
    type Response = http::Response<ResBody>;
    type Error = S::Error;
    type Future = tower::util::future::EitherResponseFuture<
        S::Future,
        Ready<Result<Self::Response, S::Error>>,
    >;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.inner.poll_ready(context)
    }

    fn call(&mut self, request: http::Request<ReqBody>) -> Self::Future {
        let mut service: Either<&mut S, Forbidden<ResBody, S::Error>> = if request
            .extensions()
            .get::<ConnectionHello>()
            .is_some()
        {
            Either::Left(&mut self.inner)
        } else {
            log::warn!(event = "sdk.request_refused", path = request.uri().path(); "refused a request that did not arrive on a verified Vanguard connection");
            Either::Right(Forbidden(PhantomData))
        };
        service.call(request)
    }
}

/// Answers `403`.
struct Forbidden<ResBody, E>(PhantomData<fn() -> (ResBody, E)>);

impl<Req, ResBody: Default, E> Service<Req> for Forbidden<ResBody, E> {
    type Response = http::Response<ResBody>;
    type Error = E;
    type Future = Ready<Result<http::Response<ResBody>, E>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), E>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _: Req) -> Self::Future {
        let mut response = http::Response::new(ResBody::default());
        *response.status_mut() = http::StatusCode::FORBIDDEN;
        ready(Ok(response))
    }
}
