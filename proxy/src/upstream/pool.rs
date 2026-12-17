//! Per-worker upstream connections: reuse, bounds, and trimming after bursts.
//!
//! Every new connection starts with a connection hello for one service version and
//! replica ([`crate::hello`]), so a pooled connection is reused only for requests to that
//! same target. The pool never awaits. Callers take a sender out (`checkout`), connect with [`connect`]
//! when there is none, send, and hand the sender back (`checkin`). No `RefCell` borrow of
//! the pool is held across an `await`.

use super::{
    preamble::{HelloAnswer, Preamble},
    timeouts::WriteTimeout,
    tls::UpstreamTls,
};
use crate::{
    body::RequestBody,
    hello::{self, HelloTarget, SigningKey},
};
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
    rc::Rc,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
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
    /// HTTP/1.1 connections one origin keeps, idle or with a request in flight.
    pub max_idle_per_origin: usize,
    /// Idle HTTP/1.1 connections across origins; one with a request in flight does not
    /// count.
    pub max_idle_total: usize,
    /// Idle connections close after this long, except each origin's most recent one…
    pub idle_timeout: Duration,
    /// …which may wait this long for the next request.
    pub retain_timeout: Duration,
}

impl Default for PoolLimits {
    fn default() -> Self {
        // Enough idle connections for the concurrency one origin sees, so a busy origin
        // does not close and reopen connections every cycle (which exhausts local ports and
        // signs a hello for each). An origin may use the whole worker's allowance: at 64,
        // 128 requests in flight to one origin opened 333 connections a second and 256
        // opened 922 (2026-12-17-connection-capacity.md). The idle trim releases them
        // within a second after load falls (2026-12-15-memory.md). Connections with a
        // request in flight do not count against the total, so a busy origin leaves other
        // origins their idle connections.
        Self {
            max_idle_per_origin: 256,
            max_idle_total: 256,
            idle_timeout: Duration::from_millis(500),
            retain_timeout: Duration::from_secs(30),
        }
    }
}

/// The target a connection's hello named. Allocated once per connection and shared, on
/// this worker only, by the pool and the request using the connection.
#[derive(Debug, PartialEq, Eq)]
pub struct HelloIdentity {
    service: Box<str>,
    replica: Box<str>,
}

impl HelloIdentity {
    fn new(target: HelloTarget<'_>) -> Rc<Self> {
        Rc::new(Self {
            service: target.service.into(),
            replica: target.replica.into(),
        })
    }

    fn is(&self, target: HelloTarget<'_>) -> bool {
        *self.service == *target.service && *self.replica == *target.replica
    }
}

/// A connection's request side with the target its hello named and the replica's answer
/// to that hello.
pub struct HelloSender {
    pub sender: Sender,
    pub identity: Rc<HelloIdentity>,
    pub answer: Arc<HelloAnswer>,
}

struct Idle {
    sender: http1::SendRequest<RequestBody>,
    identity: Rc<HelloIdentity>,
    answer: Arc<HelloAnswer>,
    since: Instant,
}

struct Multiplexed {
    sender: http2::SendRequest<RequestBody>,
    identity: Rc<HelloIdentity>,
    answer: Arc<HelloAnswer>,
    last_used: Instant,
}

#[derive(Default)]
pub struct Pool {
    limits: PoolLimits,
    http1: HashMap<Origin, Vec<Idle>>,
    /// One connection per origin and target; an origin almost always has one target.
    http2: HashMap<Origin, Vec<Multiplexed>>,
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

    /// A sender that can take a request now, if the pool has one for `origin` whose hello
    /// named `target`.
    pub fn checkout(
        &mut self,
        origin: Origin,
        target: HelloTarget<'_>,
        now: Instant,
    ) -> Option<HelloSender> {
        match origin.protocol {
            Protocol::H2 => {
                let entries = self.http2.get_mut(&origin)?;
                entries.retain(|entry| !entry.sender.is_closed());
                let entry = entries.iter_mut().find(|entry| entry.identity.is(target))?;
                entry.last_used = now;
                Some(HelloSender {
                    sender: Sender::Http2(entry.sender.clone()),
                    identity: Rc::clone(&entry.identity),
                    answer: Arc::clone(&entry.answer),
                })
            }
            Protocol::Http1 => {
                let idle = self.http1.get_mut(&origin)?;
                idle.retain(|entry| !entry.sender.is_closed());
                // Most recently returned first: its buffers are warmest.
                let position = idle
                    .iter()
                    .rposition(|entry| entry.identity.is(target) && entry.sender.is_ready())?;
                let entry = idle.swap_remove(position);
                Some(HelloSender {
                    sender: Sender::Http1(entry.sender),
                    identity: entry.identity,
                    answer: entry.answer,
                })
            }
        }
    }

    /// Returns a sender after its request was sent. An HTTP/1.1 connection becomes ready
    /// again once the response body ends; until then checkout skips it.
    pub fn checkin(&mut self, origin: Origin, sender: HelloSender, now: Instant) {
        let HelloSender {
            sender,
            identity,
            answer,
        } = sender;
        match sender {
            Sender::Http2(sender) => {
                if sender.is_closed() {
                    return;
                }
                let entries = self.http2.entry(origin).or_default();
                match entries.iter_mut().find(|entry| {
                    Rc::ptr_eq(&entry.identity, &identity) || entry.identity == identity
                }) {
                    // The pooled connection, or a newer one to the same target.
                    Some(entry) => {
                        entry.sender = sender;
                        entry.identity = identity;
                        entry.answer = answer;
                        entry.last_used = now;
                    }
                    None => entries.push(Multiplexed {
                        sender,
                        identity,
                        answer,
                        last_used: now,
                    }),
                }
            }
            Sender::Http1(sender) => {
                if sender.is_closed() || self.idle_full() {
                    return;
                }
                let idle = self.http1.entry(origin).or_default();
                if idle.len() < self.limits.max_idle_per_origin {
                    idle.push(Idle {
                        sender,
                        identity,
                        answer,
                        since: now,
                    });
                }
            }
        }
    }

    /// Closes connections that have been idle too long, and returns how many it closed.
    /// Call it on a short interval.
    pub fn trim(&mut self, now: Instant) -> usize {
        let limits = self.limits;
        let before = self.idle_total() + self.multiplexed_total();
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
        // Connections that were in flight when they came back may since have left more idle
        // ones than the total; the oldest go.
        let mut idle_since: Vec<Instant> = self
            .http1
            .values()
            .flatten()
            .filter(|entry| entry.sender.is_ready())
            .map(|entry| entry.since)
            .collect();
        if idle_since.len() > limits.max_idle_total {
            idle_since.sort_unstable();
            let kept_from = idle_since[idle_since.len() - limits.max_idle_total];
            self.http1.retain(|_, idle| {
                idle.retain(|entry| !entry.sender.is_ready() || entry.since >= kept_from);
                !idle.is_empty()
            });
        }
        self.http2.retain(|_, entries| {
            entries.retain(|entry| {
                !entry.sender.is_closed()
                    && now.saturating_duration_since(entry.last_used) < limits.retain_timeout
            });
            !entries.is_empty()
        });
        before - self.idle_total() - self.multiplexed_total()
    }

    fn idle_total(&self) -> usize {
        self.http1.values().map(Vec::len).sum()
    }

    /// Whether the worker keeps its maximum of idle HTTP/1.1 connections. A connection
    /// whose request is still in flight is in the pool but not idle, so a busy origin does
    /// not keep other origins from keeping theirs; in-flight connections are bounded by the
    /// client connections. Readiness is counted only at the cap.
    fn idle_full(&self) -> bool {
        self.idle_total() >= self.limits.max_idle_total
            && self
                .http1
                .values()
                .flatten()
                .filter(|entry| entry.sender.is_ready())
                .count()
                >= self.limits.max_idle_total
    }

    fn multiplexed_total(&self) -> usize {
        self.http2.values().map(Vec::len).sum()
    }

    #[cfg(test)]
    fn idle(&self, origin: Origin) -> usize {
        self.http1.get(&origin).map_or(0, Vec::len)
    }
}

/// What a new connection's hello says and signs.
#[derive(Clone, Copy, Debug)]
pub struct Hello<'a> {
    pub key: &'a SigningKey,
    pub target: HelloTarget<'a>,
}

/// Opens a new connection with its connection hello, and spawns its driver on the current
/// `LocalSet`. The hello goes out in front of the first write. With `tls`, the hello comes
/// first and the TLS handshake after it verifies the certificate against that name,
/// whatever address was dialed. The connect timeout covers the TLS and HTTP/2 handshakes;
/// writes that stay blocked for `write_timeout` fail the connection.
pub async fn connect(
    origin: Origin,
    hello: Hello<'_>,
    tls: Option<(&str, &UpstreamTls)>,
    connect_timeout: Duration,
    write_timeout: Duration,
) -> io::Result<HelloSender> {
    let deadline = time::Instant::now() + connect_timeout;
    let timed_out = |_| io::Error::new(io::ErrorKind::TimedOut, "upstream connect timed out");
    let stream = timeout_at(deadline, TcpStream::connect(origin.address))
        .await
        .map_err(timed_out)??;
    stream.set_nodelay(true)?;
    let source = stream.local_addr()?;
    let signed_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs());
    let mut preamble = Vec::new();
    hello::encode(
        hello.key,
        hello.target,
        source,
        origin.address,
        signed_at,
        &mut preamble,
    );
    // Sent with the first bytes that follow it: the TLS ClientHello, the HTTP/2 preface or
    // the first request head. The first bytes back say whether the replica accepted it.
    let answer = Arc::new(HelloAnswer::default());
    let stream = Preamble::new(stream, preamble, Arc::clone(&answer));
    log::debug!(event = "upstream.hello_sent", address:% = origin.address, service = hello.target.service, replica = hello.target.replica; "opened a connection with a hello");
    let identity = HelloIdentity::new(hello.target);
    let Some((name, upstream_tls)) = tls else {
        let sender = handshake(origin.protocol, WriteTimeout::new(stream, write_timeout)).await?;
        return Ok(HelloSender {
            sender,
            identity,
            answer,
        });
    };
    let name = ServerName::try_from(name.to_owned())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid TLS server name"))?;
    let connector = upstream_tls.connector(origin.protocol);
    let stream = timeout_at(deadline, connector.connect(name, stream))
        .await
        .map_err(timed_out)?
        .map_err(|error| match answer.refusal() {
            // The replica refused the hello instead of starting TLS.
            Some(refusal) => io::Error::new(io::ErrorKind::ConnectionRefused, refusal),
            None => error,
        })?;
    let sender = handshake(origin.protocol, WriteTimeout::new(stream, write_timeout)).await?;
    Ok(HelloSender {
        sender,
        identity,
        answer,
    })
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

    const ORDERS: HelloTarget<'static> = HelloTarget {
        service: "orders@1.0.0",
        replica: "orders-1",
    };

    thread_local! {
        static KEY: &'static SigningKey = Box::leak(Box::new(
            SigningKey::from_row(&crate::fixtures::signing_key_row()).unwrap(),
        ));
    }

    fn hello(target: HelloTarget<'static>) -> Hello<'static> {
        Hello {
            key: KEY.with(|key| *key),
            target,
        }
    }

    fn origin(upstream: &TestUpstream, protocol: Protocol) -> Origin {
        Origin {
            address: upstream.addr,
            protocol,
            tls: None,
        }
    }

    /// One request through the pool, the way forwarding uses it.
    async fn send(pool: &RefCell<Pool>, origin: Origin, close: bool) {
        send_to(pool, origin, ORDERS, close).await;
    }

    async fn send_to(
        pool: &RefCell<Pool>,
        origin: Origin,
        target: HelloTarget<'static>,
        close: bool,
    ) {
        let checked_out = pool.borrow_mut().checkout(origin, target, Instant::now());
        let mut sender = match checked_out {
            Some(sender) => sender,
            None => connect(origin, hello(target), None, CONNECT, CONNECT)
                .await
                .unwrap(),
        };
        sender.sender.ready().await.unwrap();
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
            .sender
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
    async fn a_busy_origin_keeps_a_connection_for_each_request_it_had_in_flight() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::from_millis(50)).await;
                let pool = Rc::new(RefCell::new(Pool::default()));
                let origin = origin(&upstream, Protocol::Http1);
                // Two waves of 128 concurrent requests, more than the 64 a busy origin
                // used to keep: the second wave reuses every connection of the first.
                for _ in 0..2 {
                    let sends: Vec<_> = (0..128)
                        .map(|_| {
                            let pool = Rc::clone(&pool);
                            tokio::task::spawn_local(
                                async move { send(&pool, origin, false).await },
                            )
                        })
                        .collect();
                    for send in sends {
                        send.await.unwrap();
                    }
                    settle().await;
                }
                assert_eq!(upstream.observed.accepted.get(), 128);
                assert_eq!(pool.borrow().idle(origin), 128);
            })
            .await;
    }

    /// One request the way forwarding sends it: the sender goes back to the pool as soon as
    /// the request is sent, and becomes idle when the response body ends.
    async fn forward(pool: &RefCell<Pool>, origin: Origin) {
        let checked_out = pool.borrow_mut().checkout(origin, ORDERS, Instant::now());
        let mut sender = match checked_out {
            Some(sender) => sender,
            None => connect(origin, hello(ORDERS), None, CONNECT, CONNECT)
                .await
                .unwrap(),
        };
        sender.sender.ready().await.unwrap();
        let request = Request::builder()
            .uri("/")
            .header("host", "upstream")
            .body(RequestBody::Empty)
            .unwrap();
        let response = sender.sender.send(request);
        pool.borrow_mut().checkin(origin, sender, Instant::now());
        response.await.unwrap().into_body().collect().await.unwrap();
    }

    #[tokio::test]
    async fn a_busy_origin_does_not_keep_another_origin_from_pooling() {
        LocalSet::new()
            .run_until(async {
                let busy = TestUpstream::start(Speaks::Http1, Duration::from_millis(200)).await;
                let quiet = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let pool = Rc::new(RefCell::new(Pool::new(PoolLimits {
                    max_idle_per_origin: 4,
                    max_idle_total: 4,
                    ..PoolLimits::default()
                })));
                let (busy_origin, quiet_origin) = (
                    origin(&busy, Protocol::Http1),
                    origin(&quiet, Protocol::Http1),
                );
                // Four requests in flight to the busy origin: their connections are back
                // in the pool, but none is idle.
                let sends: Vec<_> = (0..4)
                    .map(|_| {
                        let pool = Rc::clone(&pool);
                        tokio::task::spawn_local(async move { forward(&pool, busy_origin).await })
                    })
                    .collect();
                tokio::time::sleep(Duration::from_millis(50)).await;
                forward(&pool, quiet_origin).await;
                assert_eq!(pool.borrow().idle(quiet_origin), 1, "dropped");
                // The next request to the quiet origin reuses it.
                forward(&pool, quiet_origin).await;
                assert_eq!(quiet.observed.accepted.get(), 1);
                for send in sends {
                    send.await.unwrap();
                }
                assert_eq!(busy.observed.accepted.get(), 4);
            })
            .await;
    }

    #[tokio::test]
    async fn trimming_brings_idle_connections_back_to_the_total() {
        LocalSet::new()
            .run_until(async {
                let slow = TestUpstream::start(Speaks::Http1, Duration::from_millis(50)).await;
                let other = TestUpstream::start(Speaks::Http1, Duration::from_millis(50)).await;
                let pool = Rc::new(RefCell::new(Pool::new(PoolLimits {
                    max_idle_per_origin: 2,
                    max_idle_total: 2,
                    ..PoolLimits::default()
                })));
                // Two requests in flight to each origin: none idle while they run, so all
                // four connections go back to the pool.
                let origins = [
                    origin(&slow, Protocol::Http1),
                    origin(&other, Protocol::Http1),
                ];
                let sends: Vec<_> = origins
                    .into_iter()
                    .flat_map(|origin| [origin, origin])
                    .map(|origin| {
                        let pool = Rc::clone(&pool);
                        tokio::task::spawn_local(async move { forward(&pool, origin).await })
                    })
                    .collect();
                for send in sends {
                    send.await.unwrap();
                }
                settle().await;
                let idle = |pool: &Pool| {
                    origins
                        .iter()
                        .map(|&origin| pool.idle(origin))
                        .sum::<usize>()
                };
                assert_eq!(idle(&pool.borrow()), 4);
                pool.borrow_mut().trim(Instant::now());
                assert_eq!(idle(&pool.borrow()), 2, "more idle than the total");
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
    async fn a_new_connection_starts_with_its_hello() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let pool = RefCell::new(Pool::default());
                send(&pool, origin(&upstream, Protocol::Http1), false).await;
                send(&pool, origin(&upstream, Protocol::Http1), false).await;
                let hellos = upstream.observed.hellos.borrow();
                assert_eq!(
                    hellos.len(),
                    1,
                    "one hello per connection, none per request"
                );
                let hello = &hellos[0];
                assert_eq!(hello.service, "orders@1.0.0");
                assert_eq!(hello.replica, "orders-1");
                assert_eq!(hello.key_generation, 1);
                assert!(hello.fixture_signed);
                assert_eq!(hello.destination, upstream.addr);
                assert_eq!(hello.source, upstream.observed.peers.borrow()[0]);
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_secs();
                assert!(now.abs_diff(hello.signed_at) <= 1);
            })
            .await;
    }

    #[tokio::test]
    async fn a_connection_is_reused_only_for_the_target_its_hello_named() {
        LocalSet::new()
            .run_until(async {
                for protocol in [Protocol::Http1, Protocol::H2] {
                    let speaks = match protocol {
                        Protocol::Http1 => Speaks::Http1,
                        Protocol::H2 => Speaks::H2c,
                    };
                    let upstream = TestUpstream::start(speaks, Duration::ZERO).await;
                    let pool = RefCell::new(Pool::default());
                    let origin = origin(&upstream, protocol);
                    let billing = HelloTarget {
                        service: "billing@2.0.0",
                        replica: "orders-1",
                    };
                    let newer = HelloTarget {
                        service: "orders@1.1.0",
                        replica: "orders-1",
                    };
                    for target in [ORDERS, billing, newer, ORDERS, billing, newer] {
                        send_to(&pool, origin, target, false).await;
                    }
                    assert_eq!(upstream.observed.accepted.get(), 3, "{protocol:?}");
                    let services: Vec<_> = upstream
                        .observed
                        .hellos
                        .borrow()
                        .iter()
                        .map(|hello| hello.service.clone())
                        .collect();
                    assert_eq!(
                        services,
                        ["orders@1.0.0", "billing@2.0.0", "orders@1.1.0"],
                        "{protocol:?}"
                    );
                }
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
