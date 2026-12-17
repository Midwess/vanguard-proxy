//! Serves a named middleware's callbacks with ordinary Axum middleware.
//!
//! A provider declares the middleware in its rules (see [`crate::NamedMiddleware`]) and
//! mounts [`callback`] at the declared path, `/_vanguard/middleware/{name}` by default, on
//! its normal private listener. Vanguard never forwards client requests under
//! `/_vanguard/`.
//!
//! Compose layers with Tower's `ServiceBuilder` (for example `axum::middleware::from_fn`
//! and `from_fn_with_state`) and pass them to [`callback`] with the service's
//! [`HelloVerifier`], and serve the app with [`crate::serve`]. A callback is accepted only
//! on a connection whose hello passed, and only for a middleware the hello's service
//! version provides; anything else answers `401` and no layer runs. For each accepted
//! callback the SDK rebuilds the client's request from its metadata (no body), runs the
//! layers in their normal order, and ends with [`Approve`]:
//!
//! - If the response that comes back is the one [`Approve`] produced, possibly with
//!   headers added by layers, Vanguard forwards the request with the request headers as
//!   the layers left them (`set` and `remove` edits) and adds those response headers.
//! - Any other response, even a `2xx`, is returned to the client instead of forwarding.
//!
//! Layers can read [`GatewayContext`] with `Extension<GatewayContext>`, and the
//! connection's verified hello with `Extension<ConnectionHello>`.

use crate::hello::{ConnectionHello, HelloVerifier};
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::Request,
    http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header::HOST},
    response::{IntoResponse, Response},
    routing::post,
};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
    future::{Ready, ready},
    net::IpAddr,
    task::{Context, Poll},
};
use tower::{Layer, Service, ServiceExt};

/// Callback metadata is small; anything larger is not from Vanguard.
const MAX_CALLBACK_BYTES: usize = 64 * 1024;
/// Short-circuit bodies larger than this are cut, matching Vanguard's decision limit.
const MAX_RESPONSE_BYTES: usize = 48 * 1024;
/// Headers Vanguard keeps for itself; never sent as edits. So is every `vanguard-*` header.
const RESERVED: [&str; 9] = [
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

fn reserved(name: &HeaderName) -> bool {
    RESERVED.contains(&name.as_str()) || name.as_str().starts_with("vanguard-")
}

/// Gateway metadata about the request, read from the callback body, for layers to read.
#[derive(Clone, Debug)]
pub struct GatewayContext {
    pub client_ip: IpAddr,
    pub service: String,
    pub route: String,
    pub request_id: String,
    /// The authority the client used.
    pub authority: Option<String>,
    /// The named middleware Vanguard called, so one app can serve several names.
    pub middleware: String,
}

/// The innermost service: approves the request as the layers left it.
#[derive(Clone, Copy, Debug, Default)]
pub struct Approve;

/// The private marker that tells an approval from a layer's own response.
#[derive(Clone)]
struct Approved {
    request_headers: HeaderMap,
}

impl Service<Request> for Approve {
    type Response = Response;
    type Error = Infallible;
    type Future = Ready<Result<Response, Infallible>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request) -> Self::Future {
        let mut response = StatusCode::OK.into_response();
        response.extensions_mut().insert(Approved {
            request_headers: request.headers().clone(),
        });
        ready(Ok(response))
    }
}

/// A router with Vanguard's callback at `/`. Nest it at the named middleware's path,
/// `/_vanguard/middleware/{name}` by default, in the app [`crate::serve`] serves with
/// `verifier`. Before any layer runs, the callback must have arrived on a connection whose
/// hello passed, and name a middleware the hello's service version provides.
pub fn callback<L>(verifier: &HelloVerifier, layers: L) -> Router
where
    L: Layer<Approve>,
    L::Service:
        Service<Request, Response = Response, Error = Infallible> + Clone + Send + Sync + 'static,
    <L::Service as Service<Request>>::Future: Send + 'static,
{
    let chain = layers.layer(Approve);
    let verifier = verifier.clone();
    Router::new().route(
        "/",
        post(move |request: Request| answer(chain.clone(), verifier.clone(), request)),
    )
}

async fn answer<S>(chain: S, verifier: HelloVerifier, request: Request) -> Response
where
    S: Service<Request, Response = Response, Error = Infallible>,
{
    let (parts, body) = request.into_parts();
    // Only a request on a connection whose hello passed carries one; `crate::serve`
    // inserts it.
    let Some(hello) = parts.extensions.get::<ConnectionHello>().cloned() else {
        log::warn!(event = "sdk.callback_refused", path = parts.uri.path(); "refused a middleware callback that did not arrive on a verified Vanguard connection; serve the app with vanguard_sdk::serve");
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let Ok(body) = to_bytes(body, MAX_CALLBACK_BYTES).await else {
        return StatusCode::PAYLOAD_TOO_LARGE.into_response();
    };
    let Ok(metadata) = serde_json::from_slice::<Metadata>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    // The connection was opened for a service version; it must provide this middleware.
    if !verifier.provides(&hello, &metadata.middleware) {
        log::error!(event = "sdk.callback_refused", service = hello.service(), version = hello.version(), middleware = metadata.middleware.as_str(); "refused a callback for a middleware this service version does not provide");
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Some((mut request, original)) = metadata.into_request() else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    request.extensions_mut().insert(hello);
    let Ok(response) = chain.oneshot(request).await;
    let decision = decide(&original, response).await;
    (
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        decision.to_string(),
    )
        .into_response()
}

#[derive(Deserialize)]
struct Metadata {
    method: String,
    authority: Option<String>,
    path: String,
    #[serde(default)]
    headers: BTreeMap<String, Vec<String>>,
    client_ip: IpAddr,
    service: String,
    route: String,
    request_id: String,
    middleware: String,
}

impl Metadata {
    /// The client's request as the layers see it, and its headers before they run.
    fn into_request(self) -> Option<(Request, HeaderMap)> {
        let mut headers = HeaderMap::new();
        if let Some(authority) = &self.authority {
            headers.insert(HOST, HeaderValue::from_str(authority).ok()?);
        }
        for (name, values) in &self.headers {
            let name = HeaderName::from_bytes(name.as_bytes()).ok()?;
            for value in values {
                headers.append(name.clone(), HeaderValue::from_str(value).ok()?);
            }
        }
        let mut request = Request::builder()
            .method(Method::from_bytes(self.method.as_bytes()).ok()?)
            .uri(&self.path)
            .body(Body::empty())
            .ok()?;
        *request.headers_mut() = headers.clone();
        request.extensions_mut().insert(GatewayContext {
            client_ip: self.client_ip,
            service: self.service,
            route: self.route,
            request_id: self.request_id,
            authority: self.authority,
            middleware: self.middleware,
        });
        Some((request, headers))
    }
}

async fn decide(original: &HeaderMap, response: Response) -> Value {
    if let Some(approved) = response.extensions().get::<Approved>().cloned() {
        let (set, remove) = edits(original, &approved.request_headers);
        return json!({
            "decision": "approve",
            "request_headers": {"set": set, "remove": remove},
            "response_headers": header_object(response.headers()),
        });
    }
    let status = response.status().as_u16();
    let headers = header_object(response.headers());
    let body = body_prefix(response.into_body(), MAX_RESPONSE_BYTES).await;
    let body = String::from_utf8_lossy(&body).into_owned();
    json!({"decision": "respond", "status": status, "headers": headers, "body": body})
}

/// The first `limit` bytes of `body`; the rest is not read. A body that fails partway
/// gives what arrived before the failure.
async fn body_prefix(mut body: Body, limit: usize) -> Vec<u8> {
    use http_body_util::BodyExt;
    let mut prefix = Vec::new();
    while prefix.len() < limit {
        let Some(Ok(frame)) = body.frame().await else {
            break;
        };
        if let Ok(data) = frame.into_data() {
            let take = data.len().min(limit - prefix.len());
            prefix.extend_from_slice(&data[..take]);
        }
    }
    prefix
}

/// Headers the layers added or changed (all their values), and headers they removed.
fn edits(original: &HeaderMap, edited: &HeaderMap) -> (Map<String, Value>, Vec<String>) {
    let mut set = Map::new();
    for name in edited.keys() {
        if reserved(name) {
            continue;
        }
        let after: Vec<_> = edited.get_all(name).iter().collect();
        let before: Vec<_> = original.get_all(name).iter().collect();
        if after != before {
            set.insert(name.as_str().to_owned(), values(&after));
        }
    }
    let remove = original
        .keys()
        .filter(|name| !edited.contains_key(*name) && !reserved(name))
        .map(|name| name.as_str().to_owned())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    (set, remove)
}

fn header_object(headers: &HeaderMap) -> Map<String, Value> {
    let mut object = Map::new();
    for name in headers.keys() {
        if reserved(name) {
            continue;
        }
        let all: Vec<_> = headers.get_all(name).iter().collect();
        object.insert(name.as_str().to_owned(), values(&all));
    }
    object
}

fn values(values: &[&HeaderValue]) -> Value {
    Value::Array(
        values
            .iter()
            .filter_map(|value| value.to_str().ok())
            .map(|value| Value::String(value.to_owned()))
            .collect(),
    )
}
