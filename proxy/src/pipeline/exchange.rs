//! Per-request components shared by the phase handlers of one exchange.

use crate::{
    plugins::RoutePlugins,
    routing::{Listener, ReplicaIndex, SelectedRoute},
};
use hyper::{
    HeaderMap, Method, StatusCode,
    body::Bytes,
    header::{CONTENT_TYPE, HeaderValue},
    http::request,
};
use std::{
    net::{IpAddr, SocketAddr},
    time::Instant,
};

/// The client's request head, moved out of Hyper's request without copying headers.
/// The body never enters the exchange; it stays with the forwarder. When the request is
/// forwarded, `parts` moves into the upstream request; `method` stays for logging.
pub struct RequestHead {
    pub parts: request::Parts,
    pub peer: IpAddr,
    pub listener: Listener,
    /// Changes plugins made to the upstream request beyond its method and headers.
    pub rewrite: UpstreamRewrite,
    method: Method,
}

/// Upstream path and host set by a plugin, applied when the forwarder builds the request.
#[derive(Default)]
pub struct UpstreamRewrite {
    /// Replaces the whole upstream path, service path and stripping included.
    pub path: Option<Box<str>>,
    /// Replaces the upstream `Host` (HTTP/1.1) or `:authority` (HTTP/2).
    pub host: Option<HeaderValue>,
}

/// Where a request came from: the client's address and the listener that accepted it.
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
    pub fn new(parts: request::Parts, client: Client) -> Self {
        let method = parts.method.clone();
        Self {
            parts,
            peer: client.peer,
            listener: client.listener,
            rewrite: UpstreamRewrite::default(),
            method,
        }
    }

    pub fn method(&self) -> &Method {
        &self.method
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

/// When the gateway received the parsed request head; the start of every timing.
pub struct RequestTimings {
    pub received: Instant,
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

impl Outcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Outcome::Finished => "finished",
            Outcome::ClientGone => "client_gone",
            Outcome::UpstreamError => "upstream_error",
        }
    }
}

/// Set once by the response body observer before the `Log` phase runs.
#[derive(Default)]
pub struct Termination(Option<Outcome>);

impl Termination {
    pub fn set(&mut self, outcome: Outcome) {
        self.0 = Some(outcome);
    }

    /// The recorded outcome; `Log` handlers only run after it is set.
    pub fn outcome(&self) -> Outcome {
        self.0.unwrap_or(Outcome::Finished)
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
}
