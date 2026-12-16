//! Per-request components shared by the phase handlers of one exchange.

use crate::{
    plugins::RoutePlugins,
    routing::{Listener, ReplicaIndex, SelectedRoute},
    signing::RequestSigning,
};
use hyper::{
    HeaderMap, Method, StatusCode, Version,
    body::Bytes,
    header::{CONTENT_TYPE, HeaderValue},
    http::request,
};
use std::{
    cell::Cell,
    fmt,
    net::{IpAddr, SocketAddr},
    time::Instant,
};

/// The client's request head, moved out of Hyper's request without copying headers.
/// The body never enters the exchange; it stays with the forwarder. When the request is
/// forwarded, `parts` moves into the upstream request; `method` and `version` stay for
/// logging.
pub struct RequestHead {
    pub parts: request::Parts,
    pub listener: Listener,
    /// Changes plugins made to the upstream request beyond its method and headers.
    pub rewrite: UpstreamRewrite,
    /// The gateway's own ID for this request, for logs and the signature's `i`.
    pub id: RequestId,
    /// Hop numbers and the header names middleware set, for gateway signatures.
    pub signing: RequestSigning,
    /// Canonical; resolved once at ingress (`crate::client_ip`). Handlers only read it.
    client_ip: IpAddr,
    /// The TCP peer, canonical. Logged next to the client IP.
    peer: IpAddr,
    method: Method,
    version: Version,
}

/// The gateway's ID for one request: 32 lowercase hex digits, like Kong's `request_id`.
/// Request headers carry it only through the `correlation-id` plugin.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequestId {
    worker: u64,
    sequence: u64,
}

#[cfg(test)]
impl RequestId {
    pub fn new(worker: u64, sequence: u64) -> Self {
        Self { worker, sequence }
    }
}

impl fmt::Display for RequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:016x}{:016x}", self.worker, self.sequence)
    }
}

/// Issues request IDs on one worker: a random prefix chosen at start and a counter, so
/// IDs stay unique across workers and restarts without drawing randomness per request.
pub struct RequestIds {
    worker: u64,
    next: Cell<u64>,
}

impl RequestIds {
    pub fn new() -> Self {
        let (worker, _) = uuid::Uuid::new_v4().as_u64_pair();
        Self {
            worker,
            next: Cell::new(0),
        }
    }

    pub fn next(&self) -> RequestId {
        let sequence = self.next.get();
        self.next.set(sequence.wrapping_add(1));
        RequestId {
            worker: self.worker,
            sequence,
        }
    }
}

/// Upstream path and host set by a plugin, applied when the forwarder builds the request.
#[derive(Default)]
pub struct UpstreamRewrite {
    /// Replaces the whole upstream path, service path and stripping included.
    pub path: Option<Box<str>>,
    /// Replaces the upstream `Host` (HTTP/1.1) or `:authority` (HTTP/2).
    pub host: Option<HeaderValue>,
}

/// The TCP connection a request arrived on: its peer address and the listener that
/// accepted it. The peer is the client IP only when it is not a trusted proxy.
#[derive(Clone, Copy, Debug)]
pub struct Client {
    pub peer: IpAddr,
    pub listener: Listener,
}

/// Tests and the cleartext listener address clients by IP alone.
impl From<IpAddr> for Client {
    fn from(peer: IpAddr) -> Self {
        Client {
            peer,
            listener: Listener::Proxy,
        }
    }
}

impl RequestHead {
    /// `client_ip` is the address `crate::client_ip::resolve` found for this request.
    pub fn new(parts: request::Parts, client: Client, client_ip: IpAddr, id: RequestId) -> Self {
        let method = parts.method.clone();
        let version = parts.version;
        Self {
            parts,
            listener: client.listener,
            rewrite: UpstreamRewrite::default(),
            id,
            signing: RequestSigning::default(),
            client_ip: client_ip.to_canonical(),
            peer: client.peer.to_canonical(),
            method,
            version,
        }
    }

    /// The client IP every handler uses: caller groups, `ip-restriction`,
    /// `rate-limiting`, the callback payload, logs and the gateway signature. The TCP
    /// peer, unless the peer is a trusted proxy that forwarded the client's address.
    pub fn client_ip(&self) -> IpAddr {
        self.client_ip
    }

    /// The TCP peer, for logs only.
    pub fn peer(&self) -> IpAddr {
        self.peer
    }

    pub fn method(&self) -> &Method {
        &self.method
    }

    /// The client's HTTP version, kept after the head is forwarded.
    pub fn version(&self) -> Version {
        self.version
    }

    /// Moves the head out for the upstream request, leaving an empty one behind.
    pub fn take_parts(&mut self) -> request::Parts {
        let (empty, ()) = hyper::Request::new(()).into_parts();
        std::mem::replace(&mut self.parts, empty)
    }

    pub fn headers(&self) -> &HeaderMap {
        &self.parts.headers
    }

    pub fn headers_mut(&mut self) -> &mut HeaderMap {
        &mut self.parts.headers
    }
}

/// The route chosen in the `Route` phase, with the snapshot revision it came from.
#[derive(Default)]
pub struct MatchedRoute(Option<SelectedRoute>);

impl MatchedRoute {
    pub fn set(&mut self, route: SelectedRoute) {
        self.0 = Some(route);
    }

    pub fn get(&self) -> Option<&SelectedRoute> {
        self.0.as_ref()
    }

    /// The plugins configured for the matched route; none before a route matches.
    pub fn plugins(&self) -> &RoutePlugins {
        self.0
            .as_ref()
            .map_or(&RoutePlugins::NONE, |route| route.matched().plugins)
    }
}

/// A response produced by Vanguard instead of an upstream.
pub struct LocalReply {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
}

/// Set by the handler that answers a request locally, before it returns `Flow::Stop`.
#[derive(Default)]
pub struct LocalResponse(Option<LocalReply>);

impl LocalResponse {
    /// Answers with Kong's error body shape: `{"message": "..."}`.
    pub fn message(&mut self, status: StatusCode, message: &str) {
        let body = serde_json::to_vec(&serde_json::json!({ "message": message }))
            .expect("a message serializes");
        self.json(status, Bytes::from(body));
    }

    /// Answers with the given headers and no body.
    pub fn empty(&mut self, status: StatusCode, headers: HeaderMap) {
        self.reply(status, headers, Bytes::new());
    }

    /// The headers of the reply set so far, to add to it.
    pub fn headers_mut(&mut self) -> Option<&mut HeaderMap> {
        self.0.as_mut().map(|reply| &mut reply.headers)
    }

    pub fn reply(&mut self, status: StatusCode, headers: HeaderMap, body: Bytes) {
        self.0 = Some(LocalReply {
            status,
            headers,
            body,
        });
    }

    /// Answers with a JSON body that is already encoded.
    pub fn json(&mut self, status: StatusCode, body: Bytes) {
        let mut headers = HeaderMap::new();
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/json; charset=utf-8"),
        );
        self.0 = Some(LocalReply {
            status,
            headers,
            body,
        });
    }

    pub fn take(&mut self) -> Option<LocalReply> {
        self.0.take()
    }
}

/// The status and headers about to be sent downstream; `Response` handlers edit them.
pub struct ResponseHead {
    pub status: StatusCode,
    pub headers: HeaderMap,
}

impl Default for ResponseHead {
    fn default() -> Self {
        Self {
            status: StatusCode::OK,
            headers: HeaderMap::new(),
        }
    }
}

/// Monotonic instants of the exchange's phases, from receipt of the parsed request head.
/// The `Log` phase turns them into durations ending at the terminal point.
pub struct RequestTimings {
    received: Instant,
    /// The start of the first and of the final upstream connection attempt.
    attempts: Option<(Instant, Instant)>,
    /// When the upstream's response head arrived.
    upstream_head: Option<Instant>,
    /// When the response head, upstream or local, was ready for the client.
    responded: Option<Instant>,
    /// How long the route's middleware chain took, every callback included, when it has
    /// one.
    middleware: Option<std::time::Duration>,
}

/// Durations in microseconds at the terminal point; phases that did not occur are `None`.
#[derive(Debug)]
pub struct PhaseDurations {
    /// From receipt to the first upstream attempt, or to a local answer's readiness.
    pub gateway_us: Option<u64>,
    /// The whole middleware chain, which `gateway_us` includes.
    pub middleware_us: Option<u64>,
    /// From the start of the final upstream attempt to the upstream's response head.
    pub upstream_ttfb_us: Option<u64>,
    /// From response-head readiness to the terminal point.
    pub response_stream_us: Option<u64>,
    pub total_us: u64,
}

impl RequestTimings {
    pub fn new(received: Instant) -> Self {
        Self {
            received,
            attempts: None,
            upstream_head: None,
            responded: None,
            middleware: None,
        }
    }

    pub fn middleware_finished(&mut self, took: std::time::Duration) {
        self.middleware = Some(took);
    }

    pub fn attempt_started(&mut self, at: Instant) {
        let first = self.attempts.map_or(at, |(first, _)| first);
        self.attempts = Some((first, at));
    }

    pub fn upstream_head_received(&mut self, at: Instant) {
        self.upstream_head = Some(at);
    }

    pub fn responded(&mut self, at: Instant) {
        self.responded = Some(at);
    }

    pub fn durations(&self, end: Instant) -> PhaseDurations {
        let micros = |from: Instant, to: Instant| {
            u64::try_from(to.saturating_duration_since(from).as_micros()).unwrap_or(u64::MAX)
        };
        let gateway_end = self.attempts.map(|(first, _)| first).or(self.responded);
        PhaseDurations {
            gateway_us: gateway_end.map(|at| micros(self.received, at)),
            middleware_us: self
                .middleware
                .map(|took| u64::try_from(took.as_micros()).unwrap_or(u64::MAX)),
            upstream_ttfb_us: self
                .attempts
                .zip(self.upstream_head)
                .map(|((_, last), head)| micros(last, head)),
            response_stream_us: self.responded.map(|at| micros(at, end)),
            total_us: micros(self.received, end),
        }
    }
}

/// How the exchange ended, from the downstream side.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The whole response, including trailers, was handed to the client transport.
    Finished,
    /// The client went away before the response body ended.
    ClientGone,
    /// The response body failed while streaming.
    UpstreamError,
}

/// What produced the response the client received.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Answer {
    /// The upstream's response.
    Upstream,
    /// Vanguard answered: no route, a plugin, or no available replica.
    #[default]
    Gateway,
    /// The upstream sent no response head within the read timeout (`504`).
    Timeout,
    /// No upstream response: the connection or exchange failed (`502`).
    UpstreamFailed,
}

/// How the exchange ended: what answered, the downstream outcome, and the final gRPC
/// status. The pipeline records the answer; the response body observer records the rest
/// before the `Log` phase runs.
#[derive(Default)]
pub struct Termination {
    outcome: Option<Outcome>,
    answer: Answer,
    grpc_status: Option<u32>,
}

impl Termination {
    pub fn set(&mut self, outcome: Outcome) {
        self.outcome = Some(outcome);
    }

    /// The recorded outcome; `Log` handlers only run after it is set.
    pub fn outcome(&self) -> Outcome {
        self.outcome.unwrap_or(Outcome::Finished)
    }

    pub fn answered(&mut self, answer: Answer) {
        self.answer = answer;
    }

    pub fn answer(&self) -> Answer {
        self.answer
    }

    /// Keeps a `grpc-status` value, from a trailers-only head or the trailers. Values
    /// that are not a decimal number are ignored.
    pub fn grpc_status_from(&mut self, value: &HeaderValue) {
        let digits = value.as_bytes();
        if (1..=10).contains(&digits.len()) && digits.iter().all(u8::is_ascii_digit) {
            self.grpc_status = std::str::from_utf8(digits)
                .ok()
                .and_then(|text| text.parse().ok());
        }
    }

    pub fn grpc_status(&self) -> Option<u32> {
        self.grpc_status
    }
}

/// The replica and address chosen in the `Balance` phase, and the addresses this request
/// already failed to connect to.
#[derive(Default)]
pub struct UpstreamTarget {
    chosen: Option<(ReplicaIndex, SocketAddr)>,
    /// Allocated only when a connection attempt fails.
    tried: Vec<SocketAddr>,
}

impl UpstreamTarget {
    pub fn set(&mut self, replica: ReplicaIndex, address: SocketAddr) {
        self.chosen = Some((replica, address));
    }

    pub fn get(&self) -> Option<(ReplicaIndex, SocketAddr)> {
        self.chosen
    }

    /// Forgets the current choice and excludes its address from the next `Balance`.
    pub fn reject_current(&mut self) {
        if let Some((_, address)) = self.chosen.take() {
            self.tried.push(address);
        }
    }

    pub fn tried(&self, address: SocketAddr) -> bool {
        self.tried.contains(&address)
    }
}

/// Values plugins keep between phases, like Kong's `kong.ctx.plugin`. The request head
/// is gone once forwarded, so `Response` handlers read what `Access` handlers kept here.
#[derive(Default)]
pub struct PluginState {
    pub correlation_id: Option<HeaderValue>,
    /// The request's `Origin`, for CORS response headers.
    pub cors_origin: Option<HeaderValue>,
    /// A preflight was answered locally or handed to the upstream; add no CORS headers.
    pub cors_preflight: bool,
    /// Rate-limit headers for the response.
    pub rate_limit_headers: Option<HeaderMap>,
    /// Response headers the middleware chain approved, merged in chain order.
    pub middleware_response_headers: Option<HeaderMap>,
}
