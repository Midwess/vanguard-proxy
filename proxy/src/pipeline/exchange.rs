//! Per-request components shared by the phase handlers of one exchange.

use crate::{plugins::RoutePlugins, routing::SelectedRoute};
use hyper::{
    HeaderMap, Method, StatusCode, Uri,
    body::Bytes,
    header::{CONTENT_TYPE, HeaderValue},
    http::request,
};
use std::{net::IpAddr, time::Instant};

/// The client's request head, moved out of Hyper's request without copying headers.
/// The body never enters the exchange; it stays with the forwarder.
pub struct RequestHead {
    pub parts: request::Parts,
    pub peer: IpAddr,
}

impl RequestHead {
    pub fn method(&self) -> &Method {
        &self.parts.method
    }

    pub fn uri(&self) -> &Uri {
        &self.parts.uri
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

    pub fn is_set(&self) -> bool {
        self.0.is_some()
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
