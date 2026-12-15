//! The callback's wire format, signature, and HTTP exchange over the upstream pool.

use crate::{
    body::RequestBody,
    pipeline::exchange::RequestHead,
    routing::{Destination, Dial, Matched, MiddlewareBinding},
    upstream::{
        dns::AddressBook,
        pool::{self, Origin, Pool, Protocol},
        tls::UpstreamTls,
    },
};
use http_body_util::{BodyExt, Limited};
use hyper::{
    HeaderMap, Method, Request, StatusCode,
    body::Bytes,
    header::{CONTENT_TYPE, HOST, HeaderName, HeaderValue},
};
use serde::{Deserialize, Serialize};
use std::{
    cell::RefCell,
    collections::BTreeMap,
    fmt, io,
    net::{IpAddr, SocketAddr},
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use tokio::time::timeout;

/// Decisions larger than this are rejected rather than buffered.
const MAX_DECISION_BYTES: usize = 64 * 1024;
/// Headers that only Vanguard may set: it keeps control of routing, authority, and
/// transport framing. A decision naming one is invalid.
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
    /// The path and query as they would be forwarded after built-in plugins.
    path: &'a str,
    /// Only the headers the binding names; a header can repeat.
    headers: BTreeMap<&'a str, Vec<&'a str>>,
    client_ip: IpAddr,
    service: &'a str,
    route: &'a str,
    request_id: String,
}

impl<'a> CallbackRequest<'a> {
    pub fn new(head: &'a RequestHead, route: &Matched<'a>, binding: &'a MiddlewareBinding) -> Self {
        let parts = &head.parts;
        let authority = parts
            .uri
            .authority()
            .map(|authority| authority.as_str())
            .or_else(|| parts.headers.get(HOST).and_then(|host| host.to_str().ok()));
        let mut headers = BTreeMap::new();
        for name in &binding.forward_headers {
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
            client_ip: head.peer,
            service: route.service.name.as_str(),
            route: route.route,
            request_id: head.id.to_string(),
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
    /// The binding predates signing secrets.
    NoSecret,
    /// The callback host has no resolved address yet.
    Unresolved,
    Connect(io::Error),
    Exchange(hyper::Error),
    Status(StatusCode),
    Invalid(&'static str),
    Timeout,
}

impl CallbackError {
    pub fn category(&self) -> &'static str {
        match self {
            CallbackError::NoSecret => "no_signing_secret",
            CallbackError::Unresolved => "unresolved",
            CallbackError::Connect(_) => "connect_failed",
            CallbackError::Exchange(_) => "exchange_failed",
            CallbackError::Status(_) => "unexpected_status",
            CallbackError::Invalid(_) => "invalid_decision",
            CallbackError::Timeout => "timeout",
        }
    }
}

impl fmt::Display for CallbackError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CallbackError::NoSecret => f.write_str("the binding has no signing secret"),
            CallbackError::Unresolved => f.write_str("the callback host has no address"),
            CallbackError::Connect(error) => write!(f, "connect failed: {error}"),
            CallbackError::Exchange(error) => write!(f, "callback exchange failed: {error}"),
            CallbackError::Status(status) => write!(f, "callback answered {status}"),
            CallbackError::Invalid(problem) => write!(f, "invalid decision: {problem}"),
            CallbackError::Timeout => f.write_str("no decision within the binding's timeout"),
        }
    }
}

/// Signs and sends the callback, and reads its decision, within the binding's timeout.
pub async fn call(
    binding: &MiddlewareBinding,
    body: Vec<u8>,
    pool: &RefCell<Pool>,
    upstream_tls: &UpstreamTls,
    addresses: &AddressBook,
) -> Result<Decision, CallbackError> {
    let key = binding.key.as_ref().ok_or(CallbackError::NoSecret)?;
    let signature = sign(key, SystemTime::now(), &body);
    let address = resolve(&binding.callback, addresses).ok_or(CallbackError::Unresolved)?;
    timeout(
        binding.timeout,
        exchange(binding, address, body, signature, pool, upstream_tls),
    )
    .await
    .map_err(|_| CallbackError::Timeout)?
}

/// `t=<unix seconds>,v1=<hex HMAC-SHA256 of "<t>." followed by the body>`.
fn sign(key: &ring::hmac::Key, now: SystemTime, body: &[u8]) -> HeaderValue {
    let timestamp = now.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
    let mut context = ring::hmac::Context::with_key(key);
    context.update(format!("{timestamp}.").as_bytes());
    context.update(body);
    let tag = context.sign();
    let mut value = format!("t={timestamp},v1=");
    for byte in tag.as_ref() {
        value.push_str(&format!("{byte:02x}"));
    }
    HeaderValue::from_str(&value).expect("ASCII")
}

fn resolve(callback: &Destination, addresses: &AddressBook) -> Option<SocketAddr> {
    match &callback.dial {
        Dial::Address(address) => Some(*address),
        Dial::Name { host, port } => addresses
            .addresses(host)
            .first()
            .map(|ip| SocketAddr::new(*ip, *port)),
    }
}

async fn exchange(
    binding: &MiddlewareBinding,
    address: SocketAddr,
    body: Vec<u8>,
    signature: HeaderValue,
    pool: &RefCell<Pool>,
    upstream_tls: &UpstreamTls,
) -> Result<Decision, CallbackError> {
    let callback = &binding.callback;
    let tls_name = callback.tls_name.as_deref();
    let (origin, pooled) = {
        let mut pool = pool.borrow_mut();
        let origin = Origin {
            address,
            protocol: Protocol::Http1,
            tls: tls_name.map(|name| pool.tls_name(name)),
        };
        (origin, pool.checkout(origin, Instant::now()))
    };
    let mut sender = match pooled {
        Some(sender) => sender,
        None => pool::connect(
            origin,
            tls_name.map(|name| (name, upstream_tls)),
            binding.timeout,
            binding.timeout,
        )
        .await
        .map_err(CallbackError::Connect)?,
    };
    sender
        .ready()
        .await
        .map_err(|error| CallbackError::Connect(io::Error::other(error)))?;
    let path = if callback.base_path.is_empty() {
        "/"
    } else {
        &callback.base_path
    };
    let request = Request::builder()
        .method(Method::POST)
        .uri(path)
        .header(HOST, callback.authority.as_str())
        .header(CONTENT_TYPE, "application/json")
        .header("vanguard-signature", signature)
        .body(RequestBody::from(Bytes::from(body)))
        .map_err(|_| CallbackError::Invalid("unbuildable callback request"))?;
    let response = sender.send(request);
    pool.borrow_mut().checkin(origin, sender, Instant::now());
    let response = response.await.map_err(CallbackError::Exchange)?;
    if response.status() != StatusCode::OK {
        return Err(CallbackError::Status(response.status()));
    }
    let bytes = Limited::new(response.into_body(), MAX_DECISION_BYTES)
        .collect()
        .await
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
                    .map(|(name, value)| Ok((request_name(name)?, value_of(value)?)))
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
    if RESERVED_REQUEST.contains(&name.as_str()) {
        return Err(CallbackError::Invalid("reserved request header"));
    }
    Ok(name)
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
