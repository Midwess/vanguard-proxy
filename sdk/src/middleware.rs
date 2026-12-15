//! Serves Vanguard's middleware callback with ordinary Axum middleware.
//!
//! Compose layers with Tower's `ServiceBuilder` (for example `axum::middleware::from_fn`
//! and `from_fn_with_state`) and pass them to [`callback`]. For each verified callback the
//! SDK rebuilds the client's request from its metadata (no body), runs the layers in their
//! normal order, and ends with [`Approve`]:
//!
//! - If the response that comes back is the one [`Approve`] produced, possibly with
//!   headers added by layers, Vanguard forwards the request with the request headers as
//!   the layers left them (`set` and `remove` edits) and adds those response headers.
//! - Any other response, even a `2xx`, is returned to the client instead of forwarding.
//!
//! Layers can read [`GatewayContext`] with `Extension<GatewayContext>`.

use crate::SigningSecret;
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
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tower::{Layer, Service, ServiceExt};

/// Callbacks signed further from now than this are rejected as replays or clock skew.
pub const MAX_SIGNATURE_AGE: Duration = Duration::from_secs(300);
/// Callback metadata is small; anything larger is not from Vanguard.
const MAX_CALLBACK_BYTES: usize = 64 * 1024;
/// Short-circuit bodies larger than this are cut, matching Vanguard's decision limit.
const MAX_RESPONSE_BYTES: usize = 48 * 1024;
/// Headers Vanguard keeps for itself; never sent as edits.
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

/// What Vanguard verified about the request, for layers to read.
#[derive(Clone, Debug)]
pub struct GatewayContext {
    pub client_ip: IpAddr,
    pub service: String,
    pub route: String,
    pub request_id: String,
    /// The authority the client used.
    pub authority: Option<String>,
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

#[derive(Debug, thiserror::Error)]
#[error("the signing secret must be hex for at least 32 bytes")]
pub struct InvalidSecret;

/// A router with Vanguard's callback at `/`. Nest it on a private listener at the path
/// registered as the binding's `callback_url`.
pub fn callback<L>(secret: &SigningSecret, layers: L) -> Result<Router, InvalidSecret>
where
    L: Layer<Approve>,
    L::Service:
        Service<Request, Response = Response, Error = Infallible> + Clone + Send + Sync + 'static,
    <L::Service as Service<Request>>::Future: Send + 'static,
{
    let bytes = secret
        .bytes()
        .filter(|bytes| bytes.len() >= 32)
        .ok_or(InvalidSecret)?;
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, &bytes);
    let chain = layers.layer(Approve);
    Ok(Router::new().route(
        "/",
        post(move |request: Request| answer(key.clone(), chain.clone(), request)),
    ))
}

async fn answer<S>(key: ring::hmac::Key, chain: S, request: Request) -> Response
where
    S: Service<Request, Response = Response, Error = Infallible>,
{
    let (parts, body) = request.into_parts();
    let Ok(body) = to_bytes(body, MAX_CALLBACK_BYTES).await else {
        return StatusCode::PAYLOAD_TOO_LARGE.into_response();
    };
    if !verified(&key, &parts.headers, &body, SystemTime::now()) {
        // Nothing of the chain runs for an unsigned, forged, or stale callback.
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Ok(metadata) = serde_json::from_slice::<Metadata>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Some((request, original)) = metadata.into_request() else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Ok(response) = chain.oneshot(request).await;
    let decision = decide(&original, response).await;
    (
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        decision.to_string(),
    )
        .into_response()
}

/// Checks `t=<seconds>,v1=<hex HMAC-SHA256 of "<t>." + body>` and its age.
fn verified(key: &ring::hmac::Key, headers: &HeaderMap, body: &[u8], now: SystemTime) -> bool {
    let Some(signature) = headers
        .get("vanguard-signature")
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    let Some((timestamp, mac)) = signature
        .strip_prefix("t=")
        .and_then(|rest| rest.split_once(",v1="))
    else {
        return false;
    };
    let Ok(seconds) = timestamp.parse::<u64>() else {
        return false;
    };
    let now = now.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
    if now.abs_diff(seconds) > MAX_SIGNATURE_AGE.as_secs() {
        return false;
    }
    let Some(mac) = SigningSecret::from_hex(mac).bytes() else {
        return false;
    };
    let mut signed = format!("{seconds}.").into_bytes();
    signed.extend_from_slice(body);
    ring::hmac::verify(key, &signed, &mac).is_ok()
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
    let body = to_bytes(response.into_body(), MAX_RESPONSE_BYTES)
        .await
        .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
        .unwrap_or_default();
    json!({"decision": "respond", "status": status, "headers": headers, "body": body})
}

/// Headers the layers added or changed (all their values), and headers they removed.
fn edits(original: &HeaderMap, edited: &HeaderMap) -> (Map<String, Value>, Vec<String>) {
    let mut set = Map::new();
    for name in edited.keys() {
        if RESERVED.contains(&name.as_str()) {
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
        .filter(|name| !edited.contains_key(*name) && !RESERVED.contains(&name.as_str()))
        .map(|name| name.as_str().to_owned())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    (set, remove)
}

fn header_object(headers: &HeaderMap) -> Map<String, Value> {
    let mut object = Map::new();
    for name in headers.keys() {
        if RESERVED.contains(&name.as_str()) {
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
