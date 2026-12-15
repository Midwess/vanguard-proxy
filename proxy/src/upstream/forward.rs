//! Sends a matched request to its chosen replica and returns the upstream response head.
//!
//! The request head is moved, never copied, and the body is handed to Hyper unread, so
//! bytes stream with Hyper's backpressure in both directions.

use super::{
    headers::remove_hop_by_hop,
    pool::{self, Origin, Pool, Protocol, Sender},
    timeouts::{ReadTimeout, timed_out},
    tls::UpstreamTls,
};
use crate::{
    body::RequestBody,
    pipeline::exchange::UpstreamRewrite,
    routing::{Replica, Scheme, SelectedRoute},
};
use hyper::{
    Request, Response, Uri, Version,
    header::{HOST, HeaderValue},
    http::{request, uri::Authority},
};
use std::{
    cell::RefCell,
    io,
    net::SocketAddr,
    time::{Duration, Instant},
};
use tokio::time::timeout;

/// Why no upstream response head arrived. Each maps to Kong's local response.
#[derive(Debug)]
pub enum ForwardError {
    /// No connection could be made (refused, unreachable, connect timeout).
    Connect(io::Error),
    /// The upstream took longer than the read timeout to send a response head.
    Timeout,
    /// The connection failed after the request started.
    Upstream(hyper::Error),
    /// The forwarded URI could not be built.
    InvalidTarget,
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
            ForwardError::InvalidTarget => {
                formatter.write_str("could not build the upstream request")
            }
        }
    }
}

/// A connection ready to take one request; nothing has been sent on it for this request.
pub struct Connection {
    origin: Origin,
    sender: Sender,
}

/// Takes a pooled connection to `address` or opens one. Failing here sends no request
/// bytes, so the caller may try another address.
pub async fn connect(
    pool: &RefCell<Pool>,
    upstream_tls: &UpstreamTls,
    route: &SelectedRoute,
    replica: &Replica,
    address: SocketAddr,
) -> Result<Connection, ForwardError> {
    let protocol = match replica.destination.scheme {
        Scheme::Http | Scheme::Https => Protocol::Http1,
        Scheme::Grpc | Scheme::Grpcs => Protocol::H2,
    };
    let service = route.matched().service;
    let tls_name = replica.destination.tls_name.as_deref();
    let (origin, checked_out) = {
        let mut pool = pool.borrow_mut();
        let origin = Origin {
            address,
            protocol,
            tls: tls_name.map(|name| pool.tls_name(name)),
        };
        (origin, pool.checkout(origin, Instant::now()))
    };
    let mut sender = match checked_out {
        Some(sender) => sender,
        None => pool::connect(
            origin,
            tls_name.map(|name| (name, upstream_tls)),
            millis(service.connect_timeout_ms),
            millis(service.write_timeout_ms),
        )
        .await
        .map_err(|error| match error.kind() {
            io::ErrorKind::TimedOut => ForwardError::Timeout,
            _ => ForwardError::Connect(error),
        })?,
    };
    // A pooled connection the upstream closed fails here, still before any bytes.
    sender
        .ready()
        .await
        .map_err(|error| ForwardError::Connect(io::Error::other(error)))?;
    Ok(Connection { origin, sender })
}

/// Sends the request on `connection` and waits for the response head. Never retried:
/// from here on the upstream may have received request bytes.
pub async fn send(
    pool: &RefCell<Pool>,
    connection: Connection,
    route: &SelectedRoute,
    replica: &Replica,
    parts: request::Parts,
    rewrite: &UpstreamRewrite,
    body: RequestBody,
) -> Result<Response<ReadTimeout>, ForwardError> {
    let Connection { origin, mut sender } = connection;
    let request = upstream_request(route, replica, origin.protocol, parts, rewrite, body)?;
    let read_timeout = millis(route.matched().service.read_timeout_ms);
    let response = sender.send(request);
    // HTTP/1.1 connections become ready again when this response's body ends.
    pool.borrow_mut().checkin(origin, sender, Instant::now());
    let response = timeout(read_timeout, response)
        .await
        .map_err(|_| ForwardError::Timeout)?
        .map_err(upstream_error)?;
    let (mut head, body) = response.into_parts();
    remove_hop_by_hop(&mut head.headers);
    Ok(Response::from_parts(
        head,
        ReadTimeout::new(body, read_timeout),
    ))
}

impl ForwardError {
    /// Whether the failure happened before any request byte reached the upstream.
    pub fn before_sending(&self) -> bool {
        matches!(self, ForwardError::Connect(_) | ForwardError::Timeout)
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
            ForwardError::InvalidTarget => "invalid_target",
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

/// Rewrites the client's head for the replica: path, authority, and protocol version.
/// A plugin's `rewrite` replaces the computed path or authority.
fn upstream_request(
    route: &SelectedRoute,
    replica: &Replica,
    protocol: Protocol,
    mut parts: request::Parts,
    rewrite: &UpstreamRewrite,
    body: RequestBody,
) -> Result<Request<RequestBody>, ForwardError> {
    let matched = route.matched();
    let query = parts.uri.query();
    let mut target = match &rewrite.path {
        Some(path) => String::with_capacity(path.len() + query.map_or(0, str::len) + 1) + path,
        None => {
            let path = parts.uri.path();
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
    if let Some(query) = query {
        target.push('?');
        target.push_str(query);
    }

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
        }
        Protocol::H2 => {
            parts.uri = Uri::builder()
                .scheme("http")
                .authority(authority)
                .path_and_query(target)
                .build()
                .map_err(|_| ForwardError::InvalidTarget)?;
            parts.version = Version::HTTP_2;
            // HTTP/2 carries the authority as `:authority`.
            parts.headers.remove(HOST);
        }
    }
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
