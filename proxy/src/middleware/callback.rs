//! One named middleware's callback: its wire format, the choice of a provider replica,
//! and the HTTP exchange over the worker's upstream pool.
//!
//! A callback goes to a current replica of the provider, chosen like an upstream request:
//! the middleware's own weighted rotation over its tiers, address health and rotation, and
//! the per-worker pool. A connect failure sends no byte, so it is retried once on another
//! replica, as is a callback whose connection hello the replica refused (it read none of
//! the callback); anything else after sending is never resent, even on a new connection.

use crate::{
    body::RequestBody,
    hello::{HelloTarget, SigningKey},
    pipeline::{
        balance::{TierOwner, log_tier_change, reachable},
        exchange::RequestHead,
    },
    routing::{Destination, Matched, MiddlewareIndex, NamedMiddleware, ReplicaIndex, Snapshot},
    upstream::{
        balance::{Balancer, RotationKey},
        dns::{AddressBook, AddressCursors},
        forward::{self, ConnectLimits, Connection},
        headers::GATEWAY_HEADER_PREFIX,
        health::Health,
        pool::{Hello, Pool, Protocol},
        preamble::HelloRefusal,
        tls::UpstreamTls,
    },
};
use http_body_util::{BodyExt, Limited};
use hyper::{
    HeaderMap, Method, Request, StatusCode, Uri,
    body::Bytes,
    header::{CONTENT_TYPE, HOST, HeaderName, HeaderValue},
};
use serde::{Deserialize, Serialize};
use std::{cell::RefCell, collections::BTreeMap, fmt, io, net::IpAddr, net::SocketAddr};
use tokio::time::{Instant, timeout_at};

/// Decisions larger than this are rejected rather than buffered.
const MAX_DECISION_BYTES: usize = 64 * 1024;
/// Headers that only Vanguard may set: it keeps control of routing, authority and
/// transport framing, and of every `vanguard-*` header. A decision naming one is invalid.
const RESERVED_REQUEST: [&str; 9] = [
    "host",
    "connection",
    "content-length",
    "keep-alive",
    "proxy-connection",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];
const FRAMING: [&str; 8] = [
    "connection",
    "content-length",
    "keep-alive",
    "proxy-connection",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

/// What the callback receives: the request's metadata, never its body.
#[derive(Serialize)]
pub struct CallbackRequest<'a> {
    method: &'a str,
    authority: Option<&'a str>,
    /// The client's path and query after built-in plugins' query edits.
    path: &'a str,
    /// Only the headers the middleware names, as earlier middleware left them; a header
    /// can repeat.
    headers: BTreeMap<&'a str, Vec<&'a str>>,
    client_ip: IpAddr,
    service: &'a str,
    route: &'a str,
    request_id: String,
    /// The named middleware called, so one app can serve several names.
    middleware: &'a str,
}

impl<'a> CallbackRequest<'a> {
    pub fn new(head: &'a RequestHead, route: &Matched<'a>, named: &'a NamedMiddleware) -> Self {
        let parts = &head.parts;
        let authority = parts
            .uri
            .authority()
            .map(|authority| authority.as_str())
            .or_else(|| parts.headers.get(HOST).and_then(|host| host.to_str().ok()));
        let mut headers = BTreeMap::new();
        for name in &named.forward_headers {
            let values: Vec<&str> = parts
                .headers
                .get_all(name)
                .iter()
                .filter_map(|value| value.to_str().ok())
                .collect();
            if !values.is_empty() {
                headers.insert(name.as_str(), values);
            }
        }
        Self {
            method: parts.method.as_str(),
            authority,
            path: parts.uri.path_and_query().map_or("/", |path| path.as_str()),
            headers,
            client_ip: head.client_ip(),
            service: route.service.name.as_str(),
            route: route.route,
            request_id: head.id.to_string(),
            middleware: &named.name,
        }
    }
}

/// The callback's answer.
pub enum Decision {
    /// Forward the request with these edits.
    Approve {
        request_headers: HeaderEdits,
        response_headers: HeaderMap,
    },
    /// Answer the client with this response instead.
    Respond {
        status: StatusCode,
        headers: HeaderMap,
        body: Bytes,
    },
}

/// Request header changes an approval asks for.
#[derive(Default)]
pub struct HeaderEdits {
    pub set: Vec<(HeaderName, HeaderValue)>,
    pub remove: Vec<HeaderName>,
}

#[derive(Debug)]
pub enum CallbackError {
    /// The provider has no eligible current replica: none registered in the middleware's
    /// groups, all unhealthy, or none resolved.
    NoReplica,
    Connect(io::Error),
    Exchange(hyper::Error),
    /// The replica refused the connection hello and read none of the callback.
    HelloRefused(HelloRefusal),
    Status(StatusCode),
    Invalid(&'static str),
    Timeout,
}

impl CallbackError {
    pub fn category(&self) -> &'static str {
        match self {
            CallbackError::NoReplica => "no_replica",
            CallbackError::Connect(_) => "connect_failed",
            CallbackError::Exchange(_) => "exchange_failed",
            CallbackError::HelloRefused(_) => "hello_refused",
            CallbackError::Status(_) => "unexpected_status",
            CallbackError::Invalid(_) => "invalid_decision",
            CallbackError::Timeout => "timeout",
        }
    }
}

impl fmt::Display for CallbackError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CallbackError::NoReplica => f.write_str("the provider has no eligible replica"),
            CallbackError::Connect(error) => write!(f, "connect failed: {error}"),
            CallbackError::Exchange(error) => write!(f, "callback exchange failed: {error}"),
            CallbackError::HelloRefused(refusal) => write!(f, "{refusal}"),
            CallbackError::Status(status) => write!(f, "callback answered {status}"),
            CallbackError::Invalid(problem) => write!(f, "invalid decision: {problem}"),
            CallbackError::Timeout => f.write_str("no decision within the middleware's timeout"),
        }
    }
}

/// The worker's upstream state, borrowed by one chain. No `RefCell` borrow is held across
/// an `await`.
pub struct WorkerUpstreams<'a> {
    pub pool: &'a RefCell<Pool>,
    pub balancer: &'a RefCell<Balancer>,
    pub cursors: &'a RefCell<AddressCursors>,
    pub health: &'a RefCell<Health>,
    pub addresses: &'a AddressBook,
    pub upstream_tls: &'a UpstreamTls,
}

impl WorkerUpstreams<'_> {
    /// A provider replica and one of its addresses, from the middleware's own rotation,
    /// skipping `excluded` and unhealthy addresses.
    fn select(
        &self,
        snapshot: &Snapshot,
        named: &NamedMiddleware,
        excluded: Option<ReplicaIndex>,
    ) -> Option<(ReplicaIndex, SocketAddr)> {
        let provider = snapshot.service(named.provider);
        let health = self.health.borrow();
        let healthy = |address: SocketAddr| health.is_healthy(address);
        let picked = self.balancer.borrow_mut().pick(
            snapshot,
            RotationKey::Middleware {
                provider: &provider.id,
                name: &named.name,
            },
            &named.tiers,
            |index| {
                Some(index) != excluded
                    && reachable(snapshot.replica(index), self.addresses, healthy)
            },
        )?;
        if let Some(change) = picked.change {
            log_tier_change(
                TierOwner::Middleware {
                    provider: &provider.name,
                    middleware: &named.name,
                },
                change,
            );
        }
        let address = self.cursors.borrow_mut().next(
            snapshot.replica(picked.replica),
            self.addresses,
            healthy,
        )?;
        Some((picked.replica, address))
    }

    /// Records a connect failure against the address's health. Running out of local ports
    /// says nothing about the provider.
    fn connect_failed(&self, address: SocketAddr, error: &io::Error) {
        if error.kind() != io::ErrorKind::AddrNotAvailable {
            self.health.borrow_mut().record_failure(address);
        }
    }
}

/// Calls one named middleware within its timeout, which covers selection, connect, the
/// retry and the exchange. A connect failure, or a refused hello on a new connection, is
/// retried once on another replica. A new connection's hello is signed with `key` for the
/// replica it goes to.
pub async fn call(
    upstreams: &WorkerUpstreams<'_>,
    snapshot: &Snapshot,
    index: MiddlewareIndex,
    body: Bytes,
    key: &SigningKey,
) -> Result<Decision, CallbackError> {
    let named = snapshot.named_middleware(index);
    let limits = ConnectLimits::of(snapshot.service(named.provider));
    let deadline = Instant::now() + named.timeout;
    let mut failed: Option<(ReplicaIndex, CallbackError)> = None;
    loop {
        let excluded = failed.as_ref().map(|(replica, _)| *replica);
        let Some((replica, address)) = upstreams.select(snapshot, named, excluded) else {
            return Err(failed.map_or(CallbackError::NoReplica, |(_, error)| error));
        };
        let candidate = snapshot.replica(replica);
        let hello = Hello {
            key,
            target: HelloTarget {
                service: snapshot.signed_service(named.provider),
                replica: &candidate.id,
            },
        };
        // What the callback's timeout leaves for this connect; a retry may get less than the
        // provider's connect timeout.
        let budget = deadline.saturating_duration_since(Instant::now());
        let acquired = timeout_at(
            deadline,
            forward::acquire(
                upstreams.pool,
                upstreams.upstream_tls,
                &candidate.destination,
                address,
                limits,
                hello,
            ),
        )
        .await;
        let connection = match acquired {
            Ok(Ok(connection)) => connection,
            Ok(Err(error)) => {
                upstreams.connect_failed(address, &error);
                log::debug!(event = "middleware.connect_failed", middleware = &*named.name, address:% = address, error:% = error; "could not connect to a middleware provider replica");
                if failed.is_some() {
                    return Err(CallbackError::Connect(error));
                }
                failed = Some((replica, CallbackError::Connect(error)));
                continue;
            }
            Err(_) => {
                // Cut short by the callback's deadline: a failure of the replica only if
                // the attempt had its whole connect timeout.
                if budget >= limits.connect {
                    upstreams.health.borrow_mut().record_failure(address);
                }
                return Err(CallbackError::Timeout);
            }
        };
        let request = callback_request(
            &candidate.destination,
            named,
            connection.protocol(),
            body.clone(),
        )?;
        match exchange(upstreams, connection, address, request, deadline).await {
            Err(CallbackError::HelloRefused(refusal)) => {
                upstreams.health.borrow_mut().record_failure(address);
                if let Some(suppressed) =
                    crate::repeats::admit("upstream.hello_refused", &candidate.id)
                {
                    log::warn!(event = "upstream.hello_refused", middleware = &*named.name, replica = &*candidate.id, address:% = address, reason = refusal.reason(), suppressed = suppressed; "the provider replica refused the connection hello");
                }
                if failed.is_some() {
                    return Err(CallbackError::HelloRefused(refusal));
                }
                failed = Some((replica, CallbackError::HelloRefused(refusal)));
            }
            decided => return decided,
        }
    }
}

/// The callback request for the chosen replica: `POST` to the replica's base path followed
/// by the middleware's path, as HTTP/1.1 for `http` and `https` replicas and HTTP/2 for
/// `grpc` and `grpcs` ones. Built in this one place, after the replica is chosen.
fn callback_request(
    destination: &Destination,
    named: &NamedMiddleware,
    protocol: Protocol,
    body: Bytes,
) -> Result<Request<RequestBody>, CallbackError> {
    let unbuildable = |_| CallbackError::Invalid("unbuildable callback request");
    let mut path = String::with_capacity(destination.base_path.len() + named.path.len());
    path.push_str(&destination.base_path);
    path.push_str(&named.path);
    let request = Request::builder()
        .method(Method::POST)
        .header(CONTENT_TYPE, "application/json");
    let request = match protocol {
        Protocol::Http1 => request
            .uri(path)
            .header(HOST, destination.authority.as_str()),
        Protocol::H2 => request.version(hyper::Version::HTTP_2).uri(
            Uri::builder()
                .scheme("http")
                .authority(destination.authority.clone())
                .path_and_query(path)
                .build()
                .map_err(unbuildable)?,
        ),
    };
    request.body(RequestBody::from(body)).map_err(unbuildable)
}

/// Sends the callback and reads its decision before `deadline`. Bytes may have reached the
/// provider, so nothing here is retried; a refused hello comes back as
/// [`CallbackError::HelloRefused`] for the caller to retry.
async fn exchange(
    upstreams: &WorkerUpstreams<'_>,
    connection: Connection,
    address: SocketAddr,
    request: Request<RequestBody>,
    deadline: Instant,
) -> Result<Decision, CallbackError> {
    let answer = connection.answer();
    let response = connection.send(upstreams.pool, request);
    let response = match timeout_at(deadline, response).await {
        Ok(response) => response.map_err(|error| match answer.refusal() {
            Some(refusal) => CallbackError::HelloRefused(refusal),
            None => CallbackError::Exchange(error),
        })?,
        Err(_) => {
            upstreams.health.borrow_mut().record_failure(address);
            return Err(CallbackError::Timeout);
        }
    };
    // Any status counts: a provider that answers is reachable.
    upstreams.health.borrow_mut().record_success(address);
    if response.status() != StatusCode::OK {
        return Err(CallbackError::Status(response.status()));
    }
    let collected = timeout_at(
        deadline,
        Limited::new(response.into_body(), MAX_DECISION_BYTES).collect(),
    )
    .await
    .map_err(|_| CallbackError::Timeout)?;
    let bytes = collected
        .map_err(|_| CallbackError::Invalid("unreadable or too large"))?
        .to_bytes();
    parse(&bytes)
}

#[derive(Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case", deny_unknown_fields)]
enum WireDecision {
    Approve {
        #[serde(default)]
        request_headers: WireEdits,
        #[serde(default)]
        response_headers: BTreeMap<String, HeaderValues>,
    },
    Respond {
        status: u16,
        #[serde(default)]
        headers: BTreeMap<String, HeaderValues>,
        #[serde(default)]
        body: String,
    },
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireEdits {
    #[serde(default)]
    set: BTreeMap<String, HeaderValues>,
    #[serde(default)]
    remove: Vec<String>,
}

/// One value, or several for a header that repeats (such as `Set-Cookie`).
#[derive(Deserialize)]
#[serde(untagged)]
enum HeaderValues {
    One(String),
    Many(Vec<String>),
}

impl HeaderValues {
    fn iter(&self) -> impl Iterator<Item = &str> {
        let values = match self {
            HeaderValues::One(value) => std::slice::from_ref(value),
            HeaderValues::Many(values) => values.as_slice(),
        };
        values.iter().map(String::as_str)
    }
}

fn parse(bytes: &[u8]) -> Result<Decision, CallbackError> {
    let decision: WireDecision =
        serde_json::from_slice(bytes).map_err(|_| CallbackError::Invalid("not a decision"))?;
    Ok(match decision {
        WireDecision::Approve {
            request_headers,
            response_headers,
        } => Decision::Approve {
            request_headers: HeaderEdits {
                set: request_headers
                    .set
                    .iter()
                    .flat_map(|(name, values)| values.iter().map(move |value| (name, value)))
                    .map(|(name, value)| Ok((request_name(name)?, set_value_of(value)?)))
                    .collect::<Result<_, CallbackError>>()?,
                remove: request_headers
                    .remove
                    .iter()
                    .map(|name| request_name(name))
                    .collect::<Result<_, _>>()?,
            },
            response_headers: response_header_map(&response_headers)?,
        },
        WireDecision::Respond {
            status,
            headers,
            body,
        } => Decision::Respond {
            status: StatusCode::from_u16(status)
                .ok()
                .filter(|status| !status.is_informational())
                .ok_or(CallbackError::Invalid("status"))?,
            headers: response_header_map(&headers)?,
            body: Bytes::from(body),
        },
    })
}

fn name_of(name: &str) -> Result<HeaderName, CallbackError> {
    HeaderName::from_bytes(name.as_bytes()).map_err(|_| CallbackError::Invalid("header name"))
}

fn request_name(name: &str) -> Result<HeaderName, CallbackError> {
    let name = name_of(name)?;
    if RESERVED_REQUEST.contains(&name.as_str()) || name.as_str().starts_with(GATEWAY_HEADER_PREFIX)
    {
        return Err(CallbackError::Invalid("reserved request header"));
    }
    Ok(name)
}

/// An approval's `set` value without leading or trailing spaces and tabs (RFC 9110 §5.5):
/// an HTTP/1.1 replica's parser drops them, so the value is the one it reads.
fn set_value_of(value: &str) -> Result<HeaderValue, CallbackError> {
    value_of(value.trim_matches([' ', '\t']))
}

fn value_of(value: &str) -> Result<HeaderValue, CallbackError> {
    HeaderValue::from_str(value).map_err(|_| CallbackError::Invalid("header value"))
}

fn header(name: &str, value: &str) -> Result<(HeaderName, HeaderValue), CallbackError> {
    Ok((name_of(name)?, value_of(value)?))
}

fn response_header_map(
    headers: &BTreeMap<String, HeaderValues>,
) -> Result<HeaderMap, CallbackError> {
    let mut map = HeaderMap::new();
    for (name, values) in headers {
        for value in values.iter() {
            let (name, value) = header(name, value)?;
            if FRAMING.contains(&name.as_str()) {
                return Err(CallbackError::Invalid("framing header"));
            }
            map.append(name, value);
        }
    }
    Ok(map)
}
