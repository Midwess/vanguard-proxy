//! Per-worker upstream connections: reuse, bounds, and trimming after bursts.
//!
//! The pool never awaits. Callers take a sender out (`checkout`), connect with [`connect`]
//! when there is none, send, and hand the sender back (`checkin`). No `RefCell` borrow of
//! the pool is held across an `await`.

use super::{timeouts::WriteTimeout, tls::UpstreamTls};
use crate::body::RequestBody;
use hyper::{
    Request, Response,
    body::Incoming,
    client::conn::{http1, http2},
};
use hyper_util::rt::TokioIo;
use rustls::pki_types::ServerName;
use std::{
    collections::HashMap,
    io,
    net::SocketAddr,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    time::{self, timeout_at},
};

/// How Vanguard talks to one upstream address.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum Protocol {
    Http1,
    /// HTTP/2: prior knowledge on cleartext (gRPC), or ALPN `h2` over TLS (gRPC over TLS).
    H2,
}

/// Connections are shared only between requests with the same origin: the same address,
/// protocol, and TLS verification name.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub struct Origin {
    pub address: SocketAddr,
    pub protocol: Protocol,
    /// Set for TLS: the name the replica's certificate was verified against.
    pub tls: Option<NameId>,
}

/// A TLS verification name interned by the pool that owns it.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub struct NameId(u32);

/// A connection's request side.
pub enum Sender {
    Http1(http1::SendRequest<RequestBody>),
    Http2(http2::SendRequest<RequestBody>),
}

impl Sender {
    /// Waits until the connection accepts another request.
    pub async fn ready(&mut self) -> hyper::Result<()> {
        match self {
            Sender::Http1(sender) => sender.ready().await,
            Sender::Http2(sender) => sender.ready().await,
        }
    }

    pub fn send(
        &mut self,
        request: Request<RequestBody>,
    ) -> impl Future<Output = hyper::Result<Response<Incoming>>> + use<> {
        match self {
            Sender::Http1(sender) => {
                futures_util::future::Either::Left(sender.send_request(request))
            }
            Sender::Http2(sender) => {
                futures_util::future::Either::Right(sender.send_request(request))
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct PoolLimits {
    pub max_idle_per_origin: usize,
    pub max_idle_total: usize,
    /// Idle connections close after this long, except each origin's most recent one…
    pub idle_timeout: Duration,
    /// …which may wait this long for the next request.
    pub retain_timeout: Duration,
}

impl Default for PoolLimits {
    fn default() -> Self {
        // Enough idle connections for the concurrency one origin sees, so a busy origin
        // does not close and reopen connections every cycle (which exhausts local ports).
        // The idle trim releases them within a second after load falls, so their memory
        // is back before the one-second post-burst sample (2026-12-15-memory.md).
        Self {
            max_idle_per_origin: 64,
            max_idle_total: 256,
            idle_timeout: Duration::from_millis(500),
            retain_timeout: Duration::from_secs(30),
        }
    }
}

struct Idle {
    sender: http1::SendRequest<RequestBody>,
    since: Instant,
}

struct Multiplexed {
    sender: http2::SendRequest<RequestBody>,
    last_used: Instant,
}

#[derive(Default)]
pub struct Pool {
    limits: PoolLimits,
    http1: HashMap<Origin, Vec<Idle>>,
    http2: HashMap<Origin, Multiplexed>,
    /// Every TLS verification name seen on this worker; replica host names, so few.
    names: HashMap<Box<str>, NameId>,
}

impl Pool {
    #[cfg(test)]
    pub fn new(limits: PoolLimits) -> Self {
        Self {
            limits,
            ..Self::default()
        }
    }

    /// The id for a TLS verification name, the same for equal names.
    pub fn tls_name(&mut self, name: &str) -> NameId {
        if let Some(id) = self.names.get(name) {
            return *id;
        }
        let id = NameId(u32::try_from(self.names.len()).expect("fewer than 2^32 host names"));
        self.names.insert(name.into(), id);
        id
    }

    /// A sender that can take a request now, if the pool has one for `origin`.
    pub fn checkout(&mut self, origin: Origin, now: Instant) -> Option<Sender> {
        match origin.protocol {
            Protocol::H2 => {
                let entry = self.http2.get_mut(&origin)?;
                if entry.sender.is_closed() {
                    self.http2.remove(&origin);
                    return None;
                }
                entry.last_used = now;
                Some(Sender::Http2(entry.sender.clone()))
            }
            Protocol::Http1 => {
                let idle = self.http1.get_mut(&origin)?;
                idle.retain(|entry| !entry.sender.is_closed());
                // Most recently returned first: its buffers are warmest.
                let position = idle.iter().rposition(|entry| entry.sender.is_ready())?;
                Some(Sender::Http1(idle.swap_remove(position).sender))
            }
        }
    }

    /// Returns a sender after its request was sent. An HTTP/1.1 connection becomes ready
    /// again once the response body ends; until then checkout skips it.
    pub fn checkin(&mut self, origin: Origin, sender: Sender, now: Instant) {
        match sender {
            Sender::Http2(sender) => {
                if !sender.is_closed() {
                    self.http2.insert(
                        origin,
                        Multiplexed {
                            sender,
                            last_used: now,
                        },
                    );
                }
            }
            Sender::Http1(sender) => {
                if sender.is_closed() || self.idle_total() >= self.limits.max_idle_total {
                    return;
                }
                let idle = self.http1.entry(origin).or_default();
                if idle.len() < self.limits.max_idle_per_origin {
                    idle.push(Idle { sender, since: now });
                }
            }
        }
    }

    /// Closes connections that have been idle too long, and returns how many it closed.
    /// Call it on a short interval.
    pub fn trim(&mut self, now: Instant) -> usize {
        let limits = self.limits;
        let before = self.idle_total() + self.http2.len();
        self.http1.retain(|_, idle| {
            idle.retain(|entry| !entry.sender.is_closed());
            let newest = idle.iter().map(|entry| entry.since).max();
            idle.retain(|entry| {
                let waited = now.saturating_duration_since(entry.since);
                let limit = if Some(entry.since) == newest {
                    limits.retain_timeout
                } else {
                    limits.idle_timeout
                };
                waited < limit
            });
            !idle.is_empty()
        });
        self.http2.retain(|_, entry| {
            !entry.sender.is_closed()
                && now.saturating_duration_since(entry.last_used) < limits.retain_timeout
        });
        before - self.idle_total() - self.http2.len()
    }

    fn idle_total(&self) -> usize {
        self.http1.values().map(Vec::len).sum()
    }

    #[cfg(test)]
    fn idle(&self, origin: Origin) -> usize {
        self.http1.get(&origin).map_or(0, Vec::len)
    }
}

/// Opens a new connection and spawns its driver on the current `LocalSet`. With `tls`,
/// the TLS handshake verifies the certificate against that name, whatever address was
/// dialed. The connect timeout covers both handshakes; writes that stay blocked for
/// `write_timeout` fail the connection.
pub async fn connect(
    origin: Origin,
    tls: Option<(&str, &UpstreamTls)>,
    connect_timeout: Duration,
    write_timeout: Duration,
) -> io::Result<Sender> {
    let deadline = time::Instant::now() + connect_timeout;
    let timed_out = |_| io::Error::new(io::ErrorKind::TimedOut, "upstream connect timed out");
    let stream = timeout_at(deadline, TcpStream::connect(origin.address))
        .await
        .map_err(timed_out)??;
    stream.set_nodelay(true)?;
    let Some((name, upstream_tls)) = tls else {
        return handshake(origin.protocol, WriteTimeout::new(stream, write_timeout)).await;
    };
    let name = ServerName::try_from(name.to_owned())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid TLS server name"))?;
    let connector = upstream_tls.connector(origin.protocol);
    let stream = timeout_at(deadline, connector.connect(name, stream))
        .await
        .map_err(timed_out)??;
    handshake(origin.protocol, WriteTimeout::new(stream, write_timeout)).await
}

/// The HTTP handshake on an established stream.
async fn handshake<S>(protocol: Protocol, stream: S) -> io::Result<Sender>
where
    // `Send` because an upgraded connection is boxed as `Send`.
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let io = TokioIo::new(stream);
    match protocol {
        Protocol::Http1 => {
            let (sender, connection) = http1::handshake(io).await.map_err(io::Error::other)?;
            tokio::task::spawn_local(async move {
                // After a `101`, the connection is handed to the response's upgrade.
                if let Err(error) = connection.with_upgrades().await {
                    log::debug!(event = "upstream.connection_failed", error:% = error; "upstream connection ended with an error");
                }
            });
            Ok(Sender::Http1(sender))
        }
        Protocol::H2 => {
            let (sender, connection) = http2::handshake(LocalExecutor, io)
                .await
                .map_err(io::Error::other)?;
            tokio::task::spawn_local(async move {
                if let Err(error) = connection.await {
                    log::debug!(event = "upstream.connection_failed", error:% = error; "upstream connection ended with an error");
                }
            });
            Ok(Sender::Http2(sender))
        }
    }
}

#[derive(Clone, Copy)]
struct LocalExecutor;

impl<F: Future + 'static> hyper::rt::Executor<F> for LocalExecutor {
    fn execute(&self, future: F) {
        tokio::task::spawn_local(future);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::upstream::testing::{Speaks, TestUpstream};
    use http_body_util::BodyExt;
    use std::{cell::RefCell, rc::Rc};
    use tokio::task::LocalSet;

    const CONNECT: Duration = Duration::from_secs(1);

    fn origin(upstream: &TestUpstream, protocol: Protocol) -> Origin {
        Origin {
            address: upstream.addr,
            protocol,
            tls: None,
        }
    }

    /// One request through the pool, the way forwarding uses it.
    async fn send(pool: &RefCell<Pool>, origin: Origin, close: bool) {
        let checked_out = pool.borrow_mut().checkout(origin, Instant::now());
        let mut sender = match checked_out {
            Some(sender) => sender,
            None => connect(origin, None, CONNECT, CONNECT).await.unwrap(),
        };
        sender.ready().await.unwrap();
        let mut request = Request::builder().uri("/");
        if origin.protocol == Protocol::H2 {
            request = request.uri(format!("http://{}/", origin.address));
        } else {
            request = request.header("host", "upstream");
        }
        if close {
            request = request.header("connection", "close");
        }
        let response = sender
            .send(request.body(RequestBody::Empty).unwrap())
            .await
            .unwrap();
        pool.borrow_mut().checkin(origin, sender, Instant::now());
        response.into_body().collect().await.unwrap();
    }

    async fn settle() {
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    #[tokio::test]
    async fn sequential_http1_requests_reuse_one_connection() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let pool = RefCell::new(Pool::default());
                for _ in 0..3 {
                    send(&pool, origin(&upstream, Protocol::Http1), false).await;
                }
                assert_eq!(upstream.observed.accepted.get(), 1);
                assert_eq!(upstream.observed.requests.get(), 3);
            })
            .await;
    }

    #[tokio::test]
    async fn concurrent_http1_requests_keep_a_bounded_idle_list() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::from_millis(30)).await;
                let pool = Rc::new(RefCell::new(Pool::new(PoolLimits {
                    max_idle_per_origin: 2,
                    ..PoolLimits::default()
                })));
                let origin = origin(&upstream, Protocol::Http1);
                let sends: Vec<_> = (0..4)
                    .map(|_| {
                        let pool = Rc::clone(&pool);
                        tokio::task::spawn_local(async move { send(&pool, origin, false).await })
                    })
                    .collect();
                for send in sends {
                    send.await.unwrap();
                }
                settle().await;
                assert_eq!(upstream.observed.accepted.get(), 4);
                assert_eq!(pool.borrow().idle(origin), 2);
                assert_eq!(
                    upstream.observed.open.get(),
                    2,
                    "extra connections stayed open"
                );
            })
            .await;
    }

    #[tokio::test]
    async fn h2c_requests_share_one_connection() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::H2c, Duration::from_millis(20)).await;
                let pool = Rc::new(RefCell::new(Pool::default()));
                let origin = origin(&upstream, Protocol::H2);
                send(&pool, origin, false).await;
                let sends: Vec<_> = (0..4)
                    .map(|_| {
                        let pool = Rc::clone(&pool);
                        tokio::task::spawn_local(async move { send(&pool, origin, false).await })
                    })
                    .collect();
                for send in sends {
                    send.await.unwrap();
                }
                assert_eq!(upstream.observed.accepted.get(), 1);
                assert_eq!(upstream.observed.requests.get(), 5);
            })
            .await;
    }

    #[tokio::test]
    async fn trimming_closes_idle_connections_and_later_the_last_one() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::from_millis(20)).await;
                let pool = Rc::new(RefCell::new(Pool::default()));
                let origin = origin(&upstream, Protocol::Http1);
                let sends: Vec<_> = (0..3)
                    .map(|_| {
                        let pool = Rc::clone(&pool);
                        tokio::task::spawn_local(async move { send(&pool, origin, false).await })
                    })
                    .collect();
                for send in sends {
                    send.await.unwrap();
                }
                assert_eq!(pool.borrow().idle(origin), 3);

                let now = Instant::now();
                assert_eq!(pool.borrow_mut().trim(now), 0, "nothing has waited yet");
                assert_eq!(pool.borrow_mut().trim(now + Duration::from_millis(600)), 2);
                assert_eq!(pool.borrow().idle(origin), 1);
                assert_eq!(pool.borrow_mut().trim(now + Duration::from_secs(31)), 1);
                assert_eq!(pool.borrow().idle(origin), 0);
                settle().await;
                assert_eq!(upstream.observed.open.get(), 0);
            })
            .await;
    }

    #[tokio::test]
    async fn closed_connections_are_not_reused() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let pool = RefCell::new(Pool::default());
                let origin = origin(&upstream, Protocol::Http1);
                send(&pool, origin, true).await;
                settle().await;
                send(&pool, origin, false).await;
                assert_eq!(upstream.observed.accepted.get(), 2);
            })
            .await;
    }
}
