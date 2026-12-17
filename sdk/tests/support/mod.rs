//! A fake admin API serving `/proxy-instances`, and small upstreams standing in for
//! proxy instances.
#![allow(dead_code)]

use axum::{
    Router,
    extract::State,
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use serde_json::{Value, json};
use std::{
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::net::TcpListener;
use vanguard_sdk::DirectoryOptions;

#[derive(Default)]
pub struct AdminState {
    pub instances: Mutex<Vec<Value>>,
    pub failing: AtomicBool,
    pub requests: AtomicUsize,
    pub not_modified: AtomicUsize,
}

pub struct FakeAdmin {
    pub url: String,
    pub state: Arc<AdminState>,
}

impl FakeAdmin {
    pub async fn start(instances: Vec<Value>) -> Self {
        let state = Arc::new(AdminState {
            instances: Mutex::new(instances),
            ..AdminState::default()
        });
        let app = Router::new()
            .route("/proxy-instances", get(list))
            .with_state(Arc::clone(&state));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await });
        Self { url, state }
    }

    pub fn requests(&self) -> usize {
        self.state.requests.load(Ordering::SeqCst)
    }

    pub fn set(&self, instances: Vec<Value>) {
        *self.state.instances.lock().unwrap() = instances;
    }
}

async fn list(State(state): State<Arc<AdminState>>, headers: HeaderMap) -> Response {
    state.requests.fetch_add(1, Ordering::SeqCst);
    if state.failing.load(Ordering::SeqCst) {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    let body = json!({"data": *state.instances.lock().unwrap()}).to_string();
    let tag = format!(
        "\"{:x}\"",
        body.len() * 31 + body.bytes().map(usize::from).sum::<usize>()
    );
    if headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
        == Some(tag.as_str())
    {
        state.not_modified.fetch_add(1, Ordering::SeqCst);
        return (StatusCode::NOT_MODIFIED, [(header::ETAG, tag)]).into_response();
    }
    (
        [
            (header::ETAG, tag),
            (header::CONTENT_TYPE, "application/json".to_owned()),
        ],
        body,
    )
        .into_response()
}

pub fn instance(id: &str, region: &str, address: SocketAddr) -> Value {
    json!({
        "id": id,
        "region": region,
        "address": address.ip().to_string(),
        "http_port": address.port(),
        "https_port": null,
        "started_at": "2026-12-15T00:00:00+00:00",
    })
}

/// Options with short intervals, for tests that wait on refreshes.
pub fn options(region: Option<&str>) -> DirectoryOptions {
    DirectoryOptions {
        region: region.map(str::to_owned),
        refresh_interval: Duration::from_millis(200),
        retry_spacing: Duration::from_millis(50),
        max_backoff: Duration::from_millis(200),
        skip_for: Duration::from_secs(5),
        ..DirectoryOptions::default()
    }
}

/// An address nothing listens on: connections to it are refused.
pub async fn refusing_address() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap()
}

/// An HTTP server that answers every request with its name, counting requests.
pub async fn named_server(name: &'static str) -> (SocketAddr, Arc<AtomicUsize>) {
    let served = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&served);
    let app = Router::new().fallback(move |body: String| {
        let counter = Arc::clone(&counter);
        async move {
            counter.fetch_add(1, Ordering::SeqCst);
            ([("x-server", name)], format!("{name}:{body}"))
        }
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await });
    (addr, served)
}

/// Signs requests the way Vanguard does, with an ed25519 key of one generation.
pub struct TestSigner {
    key_pair: ring::signature::Ed25519KeyPair,
    pub generation: u32,
}

/// The fields of one hop, before `sig`.
pub struct Hop<'a> {
    pub request_id: &'a str,
    pub hop: u16,
    /// `name@version`.
    pub service: &'a str,
    pub replica: &'a str,
    /// `rt=<route>` or `m=<middleware>`.
    pub target: &'a str,
    pub listener: &'a str,
    pub client_ip: &'a str,
    pub signed_headers: &'a [&'a str],
}

impl TestSigner {
    /// RFC 8032 section 7.1, test 1, as generation 1.
    pub fn rfc8032() -> Self {
        let hex = |text: &str| -> Vec<u8> {
            (0..text.len())
                .step_by(2)
                .map(|index| u8::from_str_radix(&text[index..index + 2], 16).unwrap())
                .collect()
        };
        let key_pair = ring::signature::Ed25519KeyPair::from_seed_and_public_key(
            &hex("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60"),
            &hex("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"),
        )
        .unwrap();
        Self {
            key_pair,
            generation: 1,
        }
    }

    /// A fresh random key as `generation`.
    pub fn generate(generation: u32) -> Self {
        let pkcs8 =
            ring::signature::Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new())
                .unwrap();
        Self {
            key_pair: ring::signature::Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap(),
            generation,
        }
    }

    /// The key as admin publishes it.
    pub fn published(&self) -> Value {
        use base64::Engine;
        use ring::signature::KeyPair;
        json!({
            "generation": self.generation,
            "algorithm": "ed25519",
            "public_key": base64::engine::general_purpose::URL_SAFE_NO_PAD
                .encode(self.key_pair.public_key().as_ref()),
            "created_at": "2026-12-16T09:00:00+00:00",
        })
    }

    /// Signs `request` as it is, at `signed_at` (unix seconds), replacing any signature:
    /// its method, authority (the URI's, else `Host`), path and query, the values of
    /// `hop.signed_headers`, and `body` for callbacks.
    pub fn sign<B>(
        &self,
        request: &mut axum::http::Request<B>,
        hop: &Hop<'_>,
        signed_at: u64,
        body: Option<&[u8]>,
    ) {
        let mut prefix = format!(
            "v2;k={};t={signed_at};i={};a={};s={};r={};{};l={};c={}",
            self.generation,
            hop.request_id,
            hop.hop,
            hop.service,
            hop.replica,
            hop.target,
            hop.listener,
            hop.client_ip
        );
        if !hop.signed_headers.is_empty() {
            prefix.push_str(";h=");
            prefix.push_str(&hop.signed_headers.join(","));
        }
        let authority = match request.uri().authority() {
            Some(authority) => authority.as_str().as_bytes().to_vec(),
            None => request
                .headers()
                .get("host")
                .map(|host| host.as_bytes().to_vec())
                .unwrap_or_default(),
        };
        let path = request
            .uri()
            .path_and_query()
            .map_or("/", |path| path.as_str())
            .to_owned();
        let mut text = prefix.clone().into_bytes();
        for line in [
            request.method().as_str().as_bytes(),
            &authority,
            path.as_bytes(),
        ] {
            text.push(b'\n');
            text.extend_from_slice(line);
        }
        for name in hop.signed_headers {
            for value in request.headers().get_all(*name) {
                text.push(b'\n');
                text.extend_from_slice(name.as_bytes());
                text.push(b':');
                text.extend_from_slice(value.as_bytes());
            }
        }
        if let Some(body) = body {
            text.push(b'\n');
            let digest = ring::digest::digest(&ring::digest::SHA256, body);
            for byte in digest.as_ref() {
                text.extend_from_slice(format!("{byte:02x}").as_bytes());
            }
        }
        use base64::Engine;
        let signature =
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(self.key_pair.sign(&text));
        request.headers_mut().insert(
            "vanguard-signature",
            format!("{prefix};sig={signature}").parse().unwrap(),
        );
    }
}

impl TestSigner {
    /// The connection hello Vanguard writes for a connection from `source` to
    /// `destination`, for `service` (`name@version`) and `replica`, signed at `signed_at`.
    pub fn hello(
        &self,
        source: SocketAddr,
        destination: SocketAddr,
        service: &str,
        replica: &str,
        signed_at: u64,
    ) -> Vec<u8> {
        let ipv6 = |address: SocketAddr| match address.ip() {
            std::net::IpAddr::V4(ip) => ip.to_ipv6_mapped(),
            std::net::IpAddr::V6(ip) => ip,
        };
        let mut addresses = Vec::new();
        let family = match (source.ip(), destination.ip()) {
            (std::net::IpAddr::V4(from), std::net::IpAddr::V4(to)) => {
                addresses.extend_from_slice(&from.octets());
                addresses.extend_from_slice(&to.octets());
                0x11
            }
            _ => {
                addresses.extend_from_slice(&ipv6(source).octets());
                addresses.extend_from_slice(&ipv6(destination).octets());
                0x21
            }
        };
        addresses.extend_from_slice(&source.port().to_be_bytes());
        addresses.extend_from_slice(&destination.port().to_be_bytes());
        let mut fields = vec![1];
        fields.extend_from_slice(&self.generation.to_be_bytes());
        fields.extend_from_slice(&signed_at.to_be_bytes());
        for text in [service, replica] {
            fields.extend_from_slice(&(text.len() as u16).to_be_bytes());
            fields.extend_from_slice(text.as_bytes());
        }
        let value = fields.len() + 64;
        let mut out = b"\r\n\r\n\0\r\nQUIT\n".to_vec();
        out.extend_from_slice(&[0x21, family]);
        out.extend_from_slice(&((addresses.len() + 3 + value) as u16).to_be_bytes());
        out.extend_from_slice(&addresses);
        out.push(0xE0);
        out.extend_from_slice(&(value as u16).to_be_bytes());
        out.extend_from_slice(&fields);
        let signature = self.key_pair.sign(&out);
        out.extend_from_slice(signature.as_ref());
        out
    }
}

/// Unix seconds now.
pub fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

/// A fake admin for gateway signing: answers startup registrations with its keys and
/// serves them at `GET /signing-keys`, counting those requests.
pub struct SigningAdmin {
    pub url: String,
    pub state: Arc<SigningState>,
}

#[derive(Default)]
pub struct SigningState {
    pub keys: Mutex<Vec<Value>>,
    pub key_requests: AtomicUsize,
    pub failing: AtomicBool,
    /// Milliseconds `GET /signing-keys` waits before answering.
    pub delay_ms: AtomicUsize,
}

impl SigningAdmin {
    pub async fn start(keys: Vec<Value>) -> Self {
        use axum::routing::put;
        let state = Arc::new(SigningState {
            keys: Mutex::new(keys),
            ..SigningState::default()
        });
        let app = Router::new()
            .route("/services/{service}/replicas/{replica}", put(registered))
            .route("/signing-keys", get(signing_keys))
            .with_state(Arc::clone(&state));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await });
        Self { url, state }
    }

    pub fn key_requests(&self) -> usize {
        self.state.key_requests.load(Ordering::SeqCst)
    }

    /// Registers `replica` of `service` at `version` providing `provides`, as an app does
    /// at startup.
    pub async fn register(
        &self,
        service: &str,
        version: &str,
        replica: &str,
        provides: &[&str],
    ) -> (vanguard_sdk::AdminClient, vanguard_sdk::Registration) {
        let admin = vanguard_sdk::AdminClient::new(&self.url, replica).unwrap();
        let group = vanguard_sdk::ReplicaGroupDefinition {
            name: "default".into(),
            priority: 0,
        };
        let rules = vanguard_sdk::ServiceRules {
            provided_middleware: provides
                .iter()
                .map(|name| vanguard_sdk::NamedMiddleware::new(*name, vec![group.clone()]))
                .collect(),
            ..vanguard_sdk::ServiceRules::default()
        };
        let definition = vanguard_sdk::ReplicaDefinition {
            destination: vanguard_sdk::ReplicaDestination::url("http://127.0.0.1:9/"),
            weight: 1,
            groups: vec!["default".into()],
        };
        let registration = admin
            .register(service, version, &rules, &definition)
            .await
            .unwrap();
        (admin, registration)
    }

    /// The gateway signature verifier built from a startup registration.
    pub async fn verifier(
        &self,
        service: &str,
        version: &str,
        replica: &str,
        provides: &[&str],
    ) -> vanguard_sdk::GatewayVerifier {
        let (admin, registration) = self.register(service, version, replica, provides).await;
        vanguard_sdk::GatewayVerifier::new(&admin, &registration).unwrap()
    }

    /// The connection hello verifier built from a startup registration.
    pub async fn hello_verifier(
        &self,
        service: &str,
        version: &str,
        replica: &str,
        provides: &[&str],
    ) -> vanguard_sdk::HelloVerifier {
        let (admin, registration) = self.register(service, version, replica, provides).await;
        vanguard_sdk::HelloVerifier::new(&admin, &registration).unwrap()
    }
}

async fn registered(State(state): State<Arc<SigningState>>, body: String) -> Response {
    let body: Value = serde_json::from_str(&body).unwrap();
    // Admin stores the version without build metadata.
    let version = body["version"]
        .as_str()
        .unwrap()
        .split('+')
        .next()
        .unwrap()
        .to_owned();
    let body = json!({
        "status": "current",
        "version": version,
        "current_version": version,
        "signing_keys": *state.keys.lock().unwrap(),
    });
    (
        [(header::CONTENT_TYPE, "application/json")],
        body.to_string(),
    )
        .into_response()
}

async fn signing_keys(State(state): State<Arc<SigningState>>) -> Response {
    state.key_requests.fetch_add(1, Ordering::SeqCst);
    let delay = state.delay_ms.load(Ordering::SeqCst);
    if delay > 0 {
        tokio::time::sleep(Duration::from_millis(delay as u64)).await;
    }
    if state.failing.load(Ordering::SeqCst) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let body = json!({"data": *state.keys.lock().unwrap()});
    (
        [(header::CONTENT_TYPE, "application/json")],
        body.to_string(),
    )
        .into_response()
}
