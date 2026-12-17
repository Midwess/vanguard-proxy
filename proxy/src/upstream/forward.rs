//! Sends a matched request to its chosen replica and returns the upstream response head.
//!
//! The request head is moved, never copied, and the body is handed to Hyper unread, so
//! bytes stream with Hyper's backpressure in both directions.

use super::{
    headers::{
        GatewayFacts, is_websocket_upgrade, join_cookies, remove_connection_options,
        remove_hop_by_hop, set_gateway_headers, set_websocket_upgrade,
    },
    pool::{self, Hello, HelloSender, Origin, Pool, Protocol},
    preamble::{HelloAnswer, HelloRefusal},
    reserved_path::is_reserved,
    timeouts::{ReadTimeout, timed_out},
    tls::UpstreamTls,
};
use crate::{
    body::RequestBody,
    hello::{HelloTarget, SigningKey},
    pipeline::exchange::UpstreamRewrite,
    routing::{Destination, Replica, Scheme, SelectedRoute},
    tunnel::UpstreamUpgrade,
};
use hyper::{
    Request, Response, StatusCode, Uri, Version,
    header::{CONNECTION, HOST, HeaderValue, UPGRADE},
    http::{request, uri::Authority},
};
use std::{
    cell::RefCell,
    io,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::time::timeout;
use vanguard_postgres::models::services;

/// Why no upstream response head arrived. Each maps to Kong's local response.
#[derive(Debug)]
pub enum ForwardError {
    /// No connection could be made (refused, unreachable, connect timeout).
    Connect(io::Error),
    /// The upstream took longer than the read timeout to send a response head.
    Timeout,
    /// The connection failed after the request started.
    Upstream(hyper::Error),
    /// The replica answered the connection's hello with a refusal, before reading any
    /// HTTP. Counted and retried like a connect failure. A connection that closes without
    /// one is an [`ForwardError::Upstream`] failure: the replica may have acted on the
    /// request.
    HelloRefused(HelloRefusal),
    /// The upstream switched protocols although the request did not ask it to.
    UnexpectedUpgrade,
    /// The forwarded URI could not be built.
    InvalidTarget,
    /// The final upstream path is under `/_vanguard/`, which only Vanguard's own middleware
    /// callbacks use. Nothing was sent; answered like an unmatched route.
    ReservedPath,
    /// The snapshot has no usable signing key for connection hellos. Nothing was dialed.
    NoSigningKey,
}

impl std::fmt::Display for ForwardError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ForwardError::Connect(error) => write!(formatter, "connect failed: {error}"),
            ForwardError::Timeout => {
                formatter.write_str("no response head before the read timeout")
            }
            ForwardError::Upstream(error) => {
                write!(formatter, "upstream connection failed: {error}")
            }
            ForwardError::HelloRefused(refusal) => write!(formatter, "{refusal}"),
            ForwardError::UnexpectedUpgrade => {
                formatter.write_str("the upstream switched protocols unasked")
            }
            ForwardError::InvalidTarget => {
                formatter.write_str("could not build the upstream request")
            }
            ForwardError::ReservedPath => {
                formatter.write_str("the upstream path is under the reserved /_vanguard/")
            }
            ForwardError::NoSigningKey => formatter.write_str("the gateway has no signing key"),
        }
    }
}

/// A connection ready to take one request; nothing has been sent on it for this request.
pub struct Connection {
    origin: Origin,
    sender: HelloSender,
}

impl Connection {
    /// Whether the replica has sent nothing on the connection yet: it was opened for this
    /// request, or it is a new HTTP/2 connection that other requests share before its
    /// first answer. A request on it can still meet a refusal of the hello, which it is
    /// resent after, so the caller keeps what that takes.
    pub fn is_unanswered(&self) -> bool {
        !self.sender.answer.is_answered()
    }

    /// The replica's answer to the connection's hello, which a failed request reads.
    pub fn answer(&self) -> Arc<HelloAnswer> {
        Arc::clone(&self.sender.answer)
    }

    /// How the connection speaks: HTTP/1.1 or HTTP/2.
    pub fn protocol(&self) -> Protocol {
        self.origin.protocol
    }

    /// Sends `request` and hands the connection back to the pool right away; an HTTP/1.1
    /// connection becomes ready again once the response body ends. The response arrives
    /// through the returned future.
    pub fn send(
        self,
        pool: &RefCell<Pool>,
        request: Request<RequestBody>,
    ) -> impl Future<Output = hyper::Result<Response<hyper::body::Incoming>>> + use<> {
        let Connection {
            origin, mut sender, ..
        } = self;
        let response = sender.sender.send(request);
        pool.borrow_mut().checkin(origin, sender, Instant::now());
        response
    }
}

/// The connect and write timeouts a new connection gets. A pooled connection keeps those
/// of whoever opened it, so every user of an origin passes the same service's limits.
#[derive(Clone, Copy, Debug)]
pub struct ConnectLimits {
    pub connect: Duration,
    pub write: Duration,
}

impl ConnectLimits {
    /// The limits of `service`, which owns the replica being dialed.
    pub fn of(service: &services::Model) -> Self {
        Self {
            connect: millis(service.connect_timeout_ms),
            write: millis(service.write_timeout_ms),
        }
    }
}

/// Takes a pooled connection to `address` whose hello named `hello`'s target, or opens
/// one with `limits` and sends the hello, speaking the protocol the destination's scheme
/// names. No request is sent, so on failure the caller may try another address.
pub async fn acquire(
    pool: &RefCell<Pool>,
    upstream_tls: &UpstreamTls,
    destination: &Destination,
    address: SocketAddr,
    limits: ConnectLimits,
    hello: Hello<'_>,
) -> io::Result<Connection> {
    let protocol = match destination.scheme {
        Scheme::Http | Scheme::Https => Protocol::Http1,
        Scheme::Grpc | Scheme::Grpcs => Protocol::H2,
    };
    let tls_name = destination.tls_name.as_deref();
    let (origin, checked_out) = {
        let mut pool = pool.borrow_mut();
        let origin = Origin {
            address,
            protocol,
            tls: tls_name.map(|name| pool.tls_name(name)),
        };
        (origin, pool.checkout(origin, hello.target, Instant::now()))
    };
    let mut sender = match checked_out {
        Some(sender) => sender,
        None => {
            pool::connect(
                origin,
                hello,
                tls_name.map(|name| (name, upstream_tls)),
                limits.connect,
                limits.write,
            )
            .await?
        }
    };
    // A pooled connection the upstream closed fails here, still before any request bytes.
    sender.sender.ready().await.map_err(io::Error::other)?;
    Ok(Connection { origin, sender })
}

/// Takes a pooled connection to `address` or opens one with the matched service's limits,
/// whose hello `key` signs for the routed service version and `replica`. Failing here
/// sends no request bytes, so the caller may try another address.
pub async fn connect(
    pool: &RefCell<Pool>,
    upstream_tls: &UpstreamTls,
    route: &SelectedRoute,
    replica: &Replica,
    address: SocketAddr,
    key: &SigningKey,
) -> Result<Connection, ForwardError> {
    let matched = route.matched();
    let limits = ConnectLimits::of(matched.service);
    let hello = Hello {
        key,
        target: HelloTarget {
            service: matched.signed_service,
            replica: &replica.id,
        },
    };
    acquire(
        pool,
        upstream_tls,
        &replica.destination,
        address,
        limits,
        hello,
    )
    .await
    .map_err(|error| match HelloRefusal::of(&error) {
        Some(refusal) => ForwardError::HelloRefused(refusal),
        None if error.kind() == io::ErrorKind::TimedOut => ForwardError::Timeout,
        None => ForwardError::Connect(error),
    })
}

/// Sends the request on `connection` to `target`, the path and query
/// [`upstream_target`] computed for the replica, and waits for the response head. From
/// here on the upstream may have received request bytes, so only
/// [`ForwardError::HelloRefused`] is retried: the replica refused the connection's hello
/// and read nothing. Vanguard's headers are the last change to its head.
#[allow(clippy::too_many_arguments)]
pub async fn send(
    pool: &RefCell<Pool>,
    connection: Connection,
    route: &SelectedRoute,
    replica: &Replica,
    parts: request::Parts,
    target: String,
    rewrite: &UpstreamRewrite,
    body: RequestBody,
    facts: GatewayFacts<'_>,
) -> Result<Response<ReadTimeout>, ForwardError> {
    let Connection { origin, mut sender } = connection;
    let answer = Arc::clone(&sender.answer);
    let request = match upstream_request(
        route,
        replica,
        origin.protocol,
        parts,
        target,
        rewrite,
        body,
        facts,
    ) {
        Ok(request) => request,
        Err(error) => {
            // Nothing was sent, so the connection stays usable.
            pool.borrow_mut().checkin(origin, sender, Instant::now());
            return Err(error);
        }
    };
    let upgrading = is_websocket_upgrade(request.version(), request.headers());
    let read_timeout = millis(route.matched().service.read_timeout_ms);
    let response = sender.sender.send(request);
    // HTTP/1.1 connections become ready again when this response's body ends. A
    // connection asked to switch protocols is never reused.
    let upgrading_on = if upgrading {
        Some(sender)
    } else {
        pool.borrow_mut().checkin(origin, sender, Instant::now());
        None
    };
    let mut response = timeout(read_timeout, response)
        .await
        .map_err(|_| ForwardError::Timeout)?
        .map_err(|error| match answer.refusal() {
            Some(refusal) => ForwardError::HelloRefused(refusal),
            None => upstream_error(error),
        })?;
    drop(upgrading_on);
    let switched = response.status() == StatusCode::SWITCHING_PROTOCOLS;
    if switched && !upgrading {
        return Err(ForwardError::UnexpectedUpgrade);
    }
    let upgrade = switched.then(|| UpstreamUpgrade {
        upgrade: hyper::upgrade::on(&mut response),
        idle_timeout: read_timeout,
    });
    let (mut head, body) = response.into_parts();
    // The upstream's `Connection` names apply to this hop only, as do the fixed fields.
    remove_connection_options(&mut head.headers);
    remove_hop_by_hop(&mut head.headers);
    if let Some(upgrade) = upgrade {
        set_websocket_upgrade(&mut head.headers);
        head.extensions.insert(upgrade);
    }
    Ok(Response::from_parts(
        head,
        ReadTimeout::new(body, read_timeout),
    ))
}

impl ForwardError {
    /// Whether the failure happened before any request byte reached the upstream, or
    /// the replica refused the hello and read none, so another replica may be tried. A
    /// reserved path is refused for every replica.
    pub fn before_sending(&self) -> bool {
        matches!(
            self,
            ForwardError::Connect(_) | ForwardError::Timeout | ForwardError::HelloRefused(_)
        )
    }

    /// A fixed label for logs and alerts; the `Display` text comes from libraries and may
    /// change between versions.
    pub fn category(&self) -> &'static str {
        match self {
            ForwardError::Connect(error) => match error.kind() {
                io::ErrorKind::ConnectionRefused => "connect_refused",
                io::ErrorKind::AddrNotAvailable => "local_ports_exhausted",
                io::ErrorKind::HostUnreachable | io::ErrorKind::NetworkUnreachable => "unreachable",
                // rustls reports handshake and certificate failures as invalid data.
                io::ErrorKind::InvalidData => "tls_failed",
                _ => "connect_failed",
            },
            ForwardError::Timeout => "timeout",
            ForwardError::Upstream(error) if error.is_parse() => "upstream_protocol",
            ForwardError::Upstream(error) if error.is_closed() || error.is_incomplete_message() => {
                "upstream_closed"
            }
            ForwardError::Upstream(_) => "upstream_failed",
            ForwardError::HelloRefused(_) => "hello_refused",
            ForwardError::UnexpectedUpgrade => "upstream_protocol",
            ForwardError::InvalidTarget => "invalid_target",
            ForwardError::ReservedPath => "reserved_path",
            ForwardError::NoSigningKey => "no_signing_key",
        }
    }
}

/// A blocked write (the write timeout) is a timeout, like nginx's; anything else is a
/// broken upstream connection.
fn upstream_error(error: hyper::Error) -> ForwardError {
    if timed_out(&error) {
        ForwardError::Timeout
    } else {
        ForwardError::Upstream(error)
    }
}

fn millis(value: i32) -> Duration {
    Duration::from_millis(u64::try_from(value).unwrap_or(1))
}

/// The path and query the request goes to on `replica`: the client's `uri` with the
/// route's prefix stripped behind the replica's base path, or a plugin's rewritten path.
/// [`ForwardError::ReservedPath`] when that path is under `/_vanguard/`, which no replica
/// is ever dialed for.
pub fn upstream_target(
    route: &SelectedRoute,
    replica: &Replica,
    uri: &Uri,
    rewrite: &UpstreamRewrite,
) -> Result<String, ForwardError> {
    let matched = route.matched();
    let query = uri.query();
    let mut target = match &rewrite.path {
        Some(path) => String::with_capacity(path.len() + query.map_or(0, str::len) + 1) + path,
        None => {
            let path = uri.path();
            let remaining = match matched.strip {
                Some(prefix) => path.strip_prefix(prefix).unwrap_or(path),
                None => path,
            };
            let base = &*replica.destination.base_path;
            let mut target =
                String::with_capacity(base.len() + remaining.len() + query.map_or(0, str::len) + 2);
            target.push_str(base);
            if !remaining.starts_with('/') {
                target.push('/');
            }
            target.push_str(remaining);
            target
        }
    };
    if is_reserved(&target, &replica.destination.base_path) {
        return Err(ForwardError::ReservedPath);
    }
    if let Some(query) = query {
        target.push('?');
        target.push_str(query);
    }
    Ok(target)
}

/// Rewrites the client's head for the replica: the path and query `target`, the
/// authority, and the protocol version. A plugin's `rewrite` replaces the authority. Sets
/// Vanguard's headers last.
#[allow(clippy::too_many_arguments)]
fn upstream_request(
    route: &SelectedRoute,
    replica: &Replica,
    protocol: Protocol,
    mut parts: request::Parts,
    target: String,
    rewrite: &UpstreamRewrite,
    body: RequestBody,
    facts: GatewayFacts<'_>,
) -> Result<Request<RequestBody>, ForwardError> {
    let matched = route.matched();
    let authority = match &rewrite.host {
        Some(host) => {
            Authority::try_from(host.as_bytes()).map_err(|_| ForwardError::InvalidTarget)?
        }
        None => matched
            .preserve_host
            .then(|| client_authority(&parts))
            .flatten()
            .unwrap_or_else(|| replica.destination.authority.clone()),
    };

    match protocol {
        Protocol::Http1 => {
            parts.uri = target.parse().map_err(|_| ForwardError::InvalidTarget)?;
            parts.version = Version::HTTP_11;
            let host = HeaderValue::from_str(authority.as_str())
                .map_err(|_| ForwardError::InvalidTarget)?;
            parts.headers.insert(HOST, host);
            join_cookies(&mut parts.headers);
        }
        Protocol::H2 => {
            parts.uri = Uri::builder()
                .scheme("http")
                .authority(authority)
                .path_and_query(target)
                .build()
                .map_err(|_| ForwardError::InvalidTarget)?;
            parts.version = Version::HTTP_2;
            // HTTP/2 carries the authority as `:authority`, and cannot switch protocols.
            parts.headers.remove(HOST);
            parts.headers.remove(CONNECTION);
            parts.headers.remove(UPGRADE);
        }
    }
    // The last change to the head: nothing can override the gateway's result. Hyper adds
    // only framing after this.
    set_gateway_headers(&mut parts.headers, facts).map_err(|_| ForwardError::InvalidTarget)?;
    Ok(Request::from_parts(parts, body))
}

/// The authority the client addressed: the request URI's (HTTP/2) or its `Host` header.
fn client_authority(parts: &request::Parts) -> Option<Authority> {
    parts.uri.authority().cloned().or_else(|| {
        parts
            .headers
            .get(HOST)
            .and_then(|host| Authority::try_from(host.as_bytes()).ok())
    })
}
