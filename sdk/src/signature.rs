//! Checks Vanguard's gateway signature, so a service accepts only requests Vanguard sent
//! it after every check passed.
//!
//! Vanguard signs every request it sends to a service, each upstream forward and each
//! middleware callback, with one gateway-wide ed25519 key. The signature travels in one
//! header, [`SIGNATURE_HEADER`]:
//!
//! ```text
//! Vanguard-Signature: v2;k=1;t=1765843200;i=7f3a9c0e5b2d4f81000000000000002a;a=2;
//!   s=orders@1.8.0;r=orders-7f9c;rt=admin;l=proxy_tls;c=203.0.113.7;h=x-user-id;sig=...
//! ```
//!
//! It names the key generation (`k`), when it was signed (`t`), Vanguard's request ID
//! (`i`, logged as `request_id`), the hop within the request (`a`), the service version
//! and replica it was meant for (`s`, `r`), the route (`rt`) or middleware (`m`), the
//! client's listener (`l`) and IP (`c`), and the headers middleware set (`h`). The
//! signature covers those fields, the method, authority, path and query the replica
//! received, the values of the headers named in `h`, and on callbacks the body.
//!
//! Build one [`GatewayVerifier`] from the startup registration, then install
//! [`GatewayVerifier::layer`] on the routes Vanguard serves:
//!
//! ```no_run
//! # async fn run(rules: vanguard_sdk::ServiceRules, replica: vanguard_sdk::ReplicaDefinition)
//! #     -> Result<(), vanguard_sdk::Error> {
//! use vanguard_sdk::{AdminClient, GatewayVerifier};
//!
//! let admin = AdminClient::new("http://vanguard-admin:8001", "orders-7f9c")?;
//! let registration = admin.register("orders", "1.8.0", &rules, &replica).await?;
//! let verifier = GatewayVerifier::new(&admin, &registration)?;
//! let app: axum::Router = axum::Router::new()
//!     // .route("/orders/{id}", get(order))
//!     .layer(verifier.layer());
//! # Ok(()) }
//! ```
//!
//! A refused request gets `401` with an empty body; gRPC clients see `UNAUTHENTICATED`.
//! Handlers read [`VerifiedGatewayRequest`] from the request extensions. Trust an identity
//! header such as `x-user-id` only when [`VerifiedGatewayRequest::is_signed_header`] says
//! middleware set it: other client headers are not signed.
//!
//! A captured request can be replayed to the same replica within the validity window.
//! [`GatewayVerifier::with_replay_cache`] refuses a second use of a signature; size it as
//! the replica's peak requests per second times 40.
//!
//! Clocks must agree: a signature is accepted from 5 seconds before `t` until 35 seconds
//! after it ([`CLOCK_SKEW`], [`SIGNATURE_VALIDITY`]).

use crate::admin::{AdminClient, Error, GatewayPublicKey, Listener, Registration};
use axum::{
    extract::OriginalUri,
    http::{HeaderName, Request, Response, StatusCode, header::HOST, request::Parts},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use ring::{
    digest::{SHA256, digest},
    signature::{ED25519, UnparsedPublicKey},
};
use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashSet},
    future::Future,
    net::IpAddr,
    num::NonZeroUsize,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::watch;
use tower::{Layer, Service};

/// The header Vanguard signs every request with, lowercase.
pub const SIGNATURE_HEADER: &str = "vanguard-signature";
/// How long a signature is valid after `t`.
pub const SIGNATURE_VALIDITY: Duration = Duration::from_secs(30);
/// The clock difference allowed in both directions.
pub const CLOCK_SKEW: Duration = Duration::from_secs(5);
/// At most one key refetch per verifier in this interval.
const REFETCH_INTERVAL: Duration = Duration::from_secs(30);
/// `86` base64url characters of a 64-byte ed25519 signature.
const SIGNATURE_CHARS: usize = 86;

/// Checks Vanguard's signature on requests to one registered replica of one service.
/// Cheap to clone; clones share keys and the replay cache.
#[derive(Clone)]
pub struct GatewayVerifier {
    replica: Arc<RegisteredReplica>,
    keys: Arc<KeyRing>,
    replays: Option<Arc<ReplayCache>>,
    /// Unix seconds now; the system clock outside tests.
    now: fn() -> u64,
}

/// What a signature must name: this replica of this service version.
struct RegisteredReplica {
    /// `service@version`, compared with `s`.
    signed_service: String,
    replica_id: String,
    provided_middleware: HashSet<String>,
}

/// The public keys this verifier knows, refetched from admin for an unknown generation.
struct KeyRing {
    /// Replaced whole by the one refetching caller, read by every verification.
    keys: watch::Sender<Arc<[VerifyingKey]>>,
    admin: AdminClient,
    /// Set by the one caller refetching. Acquired with compare-exchange and released by
    /// `Refetching::drop`, also when that caller is cancelled.
    refetching: AtomicBool,
    /// Milliseconds since `epoch` before which no refetch starts. An independent value:
    /// `Relaxed`.
    next_refetch: AtomicU64,
    epoch: Instant,
}

#[derive(Clone, Copy)]
struct VerifyingKey {
    generation: u32,
    public_key: [u8; 32],
}

/// Why a request was refused. Each variant is one check, in the order they run.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SignatureError {
    #[error("no Vanguard-Signature header")]
    Missing,
    #[error("Vanguard-Signature is not format v2")]
    UnsupportedFormat,
    #[error("malformed Vanguard-Signature: {0}")]
    Malformed(&'static str),
    #[error("unknown signing key generation {0}")]
    UnknownKey(u32),
    #[error("signed at {signed_at}, outside the validity window at {now} (unix seconds)")]
    OutsideWindow { signed_at: u64, now: u64 },
    #[error("signed for {signed}, but this replica serves {expected}")]
    WrongService { signed: String, expected: String },
    #[error("signed for replica {signed}, but this is {expected}")]
    WrongReplica { signed: String, expected: String },
    #[error("a callback signature (m={0}) reached an upstream entry point")]
    NotAForward(String),
    #[error("a forward signature (rt={0}) reached a middleware callback")]
    NotACallback(String),
    #[error("middleware {0} is not provided by this service")]
    UnknownMiddleware(String),
    #[error("the signature does not match the request")]
    BadSignature,
    #[error("request {request_id} hop {hop} was already accepted")]
    Replayed { request_id: String, hop: u16 },
    #[error("the replay cache is full")]
    ReplayCacheFull,
}

/// What a verified signature says about the request. The layer and the callback router
/// insert it into the request extensions.
#[derive(Clone, Debug)]
pub struct VerifiedGatewayRequest {
    pub service: String,
    /// The version the request was routed under, in its stored form.
    pub version: String,
    pub target: HopTarget,
    /// The listener the client used.
    pub listener: Listener,
    /// The client IP as Vanguard resolved it.
    pub client_ip: IpAddr,
    /// Vanguard's `request_id`, for joining logs.
    pub request_id: String,
    /// The hop within the request: callbacks in chain order from 0, then the forward.
    pub hop: u16,
    pub signed_at: SystemTime,
    pub key_generation: u32,
    /// Header names middleware set. Only these headers' values are signed; trust an
    /// identity header only when its name is here.
    pub signed_headers: Vec<HeaderName>,
}

/// What the signed hop called.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HopTarget {
    /// An upstream forward matched by this route.
    Route(String),
    /// A callback to this named middleware.
    Middleware(String),
}

impl VerifiedGatewayRequest {
    /// The route of an upstream forward.
    pub fn route(&self) -> Option<&str> {
        match &self.target {
            HopTarget::Route(route) => Some(route),
            HopTarget::Middleware(_) => None,
        }
    }

    /// The middleware of a callback.
    pub fn middleware(&self) -> Option<&str> {
        match &self.target {
            HopTarget::Middleware(middleware) => Some(middleware),
            HopTarget::Route(_) => None,
        }
    }

    /// Whether middleware set `name`, so its value is signed.
    pub fn is_signed_header(&self, name: &HeaderName) -> bool {
        self.signed_headers.contains(name)
    }
}

impl GatewayVerifier {
    /// Verifies requests for the registration's service, stored version, replica ID and
    /// provided middleware, with its signing keys. `admin` is kept to refetch the keys when
    /// a request names an unknown generation. Fails when a key is not a usable ed25519
    /// key.
    pub fn new(admin: &AdminClient, registration: &Registration) -> Result<Self, Error> {
        let keys = parse_keys(&registration.signing_keys)?;
        Ok(Self {
            replica: Arc::new(RegisteredReplica {
                signed_service: format!("{}@{}", registration.service(), registration.version),
                replica_id: registration.replica_id().to_owned(),
                provided_middleware: registration.provided_middleware().iter().cloned().collect(),
            }),
            keys: Arc::new(KeyRing {
                keys: watch::Sender::new(keys),
                admin: admin.clone(),
                refetching: AtomicBool::new(false),
                next_refetch: AtomicU64::new(0),
                epoch: Instant::now(),
            }),
            replays: None,
            now: unix_now,
        })
    }

    /// Opt-in: refuses a second request with the same request ID and hop until its
    /// signature expires. Holds at most `capacity` entries; when it is full of unexpired
    /// ones, new requests are refused ([`SignatureError::ReplayCacheFull`]). Size it as the
    /// replica's peak requests per second times 40.
    pub fn with_replay_cache(self, capacity: NonZeroUsize) -> Self {
        Self {
            replays: Some(Arc::new(ReplayCache::new(capacity))),
            ..self
        }
    }

    /// Verifies an upstream forward: the signature must name a route.
    pub async fn verify(&self, request: &Parts) -> Result<VerifiedGatewayRequest, SignatureError> {
        self.check(request, None).await
    }

    /// Verifies a middleware callback and its body: the signature must name a middleware
    /// this service provides.
    pub async fn verify_callback(
        &self,
        request: &Parts,
        body: &[u8],
    ) -> Result<VerifiedGatewayRequest, SignatureError> {
        self.check(request, Some(body)).await
    }

    /// A tower layer that verifies every request with [`Self::verify`] and answers `401`
    /// with an empty body when it fails.
    pub fn layer(&self) -> GatewaySignatureLayer {
        GatewaySignatureLayer {
            verifier: self.clone(),
        }
    }

    #[cfg(test)]
    fn with_clock(self, now: fn() -> u64) -> Self {
        Self { now, ..self }
    }

    /// The checks, in order; the first failure is returned. `callback_body` is `Some` for
    /// callbacks.
    async fn check(
        &self,
        request: &Parts,
        callback_body: Option<&[u8]>,
    ) -> Result<VerifiedGatewayRequest, SignatureError> {
        // 1. Format.
        let mut values = request.headers.get_all(SIGNATURE_HEADER).iter();
        let value = match (values.next(), values.next()) {
            (None, _) => return Err(SignatureError::Missing),
            (Some(value), None) => value.as_bytes(),
            (Some(_), Some(_)) => return Err(SignatureError::Malformed("repeated header")),
        };
        let signature = ParsedSignature::parse(value)?;
        // 2. Key.
        let public_key = self.keys.key(signature.generation).await?;
        // 3. Time.
        let now = (self.now)();
        let earliest = signature.signed_at.saturating_sub(CLOCK_SKEW.as_secs());
        let latest = signature
            .signed_at
            .saturating_add(SIGNATURE_VALIDITY.as_secs() + CLOCK_SKEW.as_secs());
        if now < earliest || now > latest {
            return Err(SignatureError::OutsideWindow {
                signed_at: signature.signed_at,
                now,
            });
        }
        // 4. Service version.
        let replica = &self.replica;
        if signature.service != replica.signed_service {
            return Err(SignatureError::WrongService {
                signed: signature.service.to_owned(),
                expected: replica.signed_service.clone(),
            });
        }
        // 5. Replica.
        if signature.replica != replica.replica_id {
            return Err(SignatureError::WrongReplica {
                signed: signature.replica.to_owned(),
                expected: replica.replica_id.clone(),
            });
        }
        // 6. Entry point.
        match (signature.target, callback_body) {
            (Target::Route(_), None) => {}
            (Target::Middleware(middleware), None) => {
                return Err(SignatureError::NotAForward(middleware.to_owned()));
            }
            (Target::Route(route), Some(_)) => {
                return Err(SignatureError::NotACallback(route.to_owned()));
            }
            (Target::Middleware(middleware), Some(_)) => {
                if !replica.provided_middleware.contains(middleware) {
                    return Err(SignatureError::UnknownMiddleware(middleware.to_owned()));
                }
            }
        }
        // 7. Signature, over the header bytes as received and the request.
        let text = signed_text(value, &signature, request, callback_body);
        UnparsedPublicKey::new(&ED25519, public_key)
            .verify(&text, &signature.signature)
            .map_err(|_| SignatureError::BadSignature)?;
        // 8. Replay, last, so unsigned traffic never fills the cache.
        if let Some(replays) = &self.replays {
            replays.admit(&signature, now)?;
        }
        Ok(signature.verified())
    }
}

/// Unix seconds by the system clock.
fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

/// Decodes published keys; every key must be an ed25519 key of 32 bytes.
fn parse_keys(keys: &[GatewayPublicKey]) -> Result<Arc<[VerifyingKey]>, Error> {
    keys.iter()
        .map(|key| {
            if key.algorithm != "ed25519" {
                return Err(Error::InvalidSigningKey(format!(
                    "generation {} uses unsupported algorithm {:?}",
                    key.generation, key.algorithm
                )));
            }
            if key.generation == 0 {
                return Err(Error::InvalidSigningKey("generation 0".into()));
            }
            let public_key = URL_SAFE_NO_PAD
                .decode(&key.public_key)
                .ok()
                .and_then(|bytes| <[u8; 32]>::try_from(bytes).ok())
                .ok_or_else(|| {
                    Error::InvalidSigningKey(format!(
                        "generation {} is not 32 bytes of base64url",
                        key.generation
                    ))
                })?;
            Ok(VerifyingKey {
                generation: key.generation,
                public_key,
            })
        })
        .collect()
}

impl KeyRing {
    fn find(&self, generation: u32) -> Option<[u8; 32]> {
        self.keys
            .borrow()
            .iter()
            .find(|key| key.generation == generation)
            .map(|key| key.public_key)
    }

    /// The key of `generation`, refetching the keys once if it is unknown.
    async fn key(&self, generation: u32) -> Result<[u8; 32], SignatureError> {
        if let Some(key) = self.find(generation) {
            return Ok(key);
        }
        self.refetch().await;
        self.find(generation)
            .ok_or(SignatureError::UnknownKey(generation))
    }

    /// Fetches `GET /signing-keys` unless another caller is, or one did within
    /// [`REFETCH_INTERVAL`]. Callers that do not fetch return at once.
    async fn refetch(&self) {
        let due = |now: u64| now >= self.next_refetch.load(Ordering::Relaxed);
        if !due(self.millis()) {
            return;
        }
        if self
            .refetching
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
        let _refetching = Refetching(&self.refetching);
        // Another caller may have finished a refetch between the check and the exchange.
        let now = self.millis();
        if !due(now) {
            return;
        }
        let interval = u64::try_from(REFETCH_INTERVAL.as_millis()).unwrap_or(u64::MAX);
        self.next_refetch
            .store(now.saturating_add(interval), Ordering::Relaxed);
        match self
            .admin
            .signing_keys()
            .await
            .and_then(|keys| parse_keys(&keys))
        {
            Ok(keys) => {
                self.keys.send_replace(keys);
            }
            Err(error) => {
                log::warn!("could not refetch Vanguard's signing keys: {error}");
            }
        }
    }

    fn millis(&self) -> u64 {
        u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX)
    }
}

/// Releases the refetch flag, also when the refetching caller is cancelled.
struct Refetching<'a>(&'a AtomicBool);

impl Drop for Refetching<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// Signatures this process accepted, until they expire.
struct ReplayCache {
    capacity: usize,
    /// One lookup and insert under the lock, never across an `await`. It guards data in
    /// the app's multi-threaded runtime, which has no single owner.
    entries: Mutex<ReplayEntries>,
}

#[derive(Default)]
struct ReplayEntries {
    seen: HashSet<(u128, u16)>,
    /// `(expiry, request ID, hop)`, earliest expiry first.
    expiries: BinaryHeap<Reverse<(u64, u128, u16)>>,
}

impl ReplayCache {
    fn new(capacity: NonZeroUsize) -> Self {
        Self {
            capacity: capacity.get(),
            entries: Mutex::new(ReplayEntries::default()),
        }
    }

    /// Records `(i, a)` until `t + 35`, or refuses it.
    fn admit(&self, signature: &ParsedSignature<'_>, now: u64) -> Result<(), SignatureError> {
        let key = (signature.request_id, signature.hop);
        let expiry = signature
            .signed_at
            .saturating_add(SIGNATURE_VALIDITY.as_secs() + CLOCK_SKEW.as_secs());
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let ReplayEntries { seen, expiries } = &mut *entries;
        while let Some(&Reverse((at, request_id, hop))) = expiries.peek() {
            if at >= now {
                break;
            }
            expiries.pop();
            seen.remove(&(request_id, hop));
        }
        if seen.contains(&key) {
            return Err(SignatureError::Replayed {
                request_id: format!("{:032x}", signature.request_id),
                hop: signature.hop,
            });
        }
        if seen.len() >= self.capacity {
            return Err(SignatureError::ReplayCacheFull);
        }
        seen.insert(key);
        expiries.push(Reverse((expiry, key.0, key.1)));
        Ok(())
    }
}

/// A header value parsed in the fixed field order; values borrow the received bytes.
struct ParsedSignature<'a> {
    /// The value before `;sig=`, exactly as received.
    prefix: &'a [u8],
    generation: u32,
    signed_at: u64,
    request_id: u128,
    hop: u16,
    service: &'a str,
    /// `service` split at `@`.
    service_name: &'a str,
    version: &'a str,
    replica: &'a str,
    target: Target<'a>,
    listener: Listener,
    client_ip: IpAddr,
    /// `h`, comma-separated; empty when absent.
    signed_headers: &'a str,
    signature: [u8; 64],
}

#[derive(Clone, Copy)]
enum Target<'a> {
    Route(&'a str),
    Middleware(&'a str),
}

impl<'a> ParsedSignature<'a> {
    fn parse(value: &'a [u8]) -> Result<Self, SignatureError> {
        if !value.starts_with(b"v2;") {
            return Err(SignatureError::UnsupportedFormat);
        }
        let text = std::str::from_utf8(value)
            .ok()
            .filter(|text| text.bytes().all(|byte| byte.is_ascii_graphic()))
            .ok_or(SignatureError::Malformed("not visible ASCII"))?;
        let (prefix, encoded) = text
            .split_once(";sig=")
            .ok_or(SignatureError::Malformed("sig"))?;
        let mut signature = [0; 64];
        if encoded.len() != SIGNATURE_CHARS
            || URL_SAFE_NO_PAD.decode_slice(encoded, &mut signature).ok() != Some(64)
        {
            return Err(SignatureError::Malformed("sig"));
        }
        let mut fields = prefix["v2;".len()..].split(';').map(|field| {
            field
                .split_once('=')
                .ok_or(SignatureError::Malformed("field without a value"))
        });
        let mut next = |key: &'static str| -> Result<&'a str, SignatureError> {
            match fields.next() {
                Some(Ok((name, value))) if name == key => Ok(value),
                Some(Err(error)) => Err(error),
                _ => Err(SignatureError::Malformed("fields out of order")),
            }
        };
        let generation = decimal(next("k")?)
            .and_then(|k| u32::try_from(k).ok())
            .filter(|k| *k >= 1)
            .ok_or(SignatureError::Malformed("k"))?;
        let signed_at = decimal(next("t")?).ok_or(SignatureError::Malformed("t"))?;
        let request_id = next("i")?;
        if request_id.len() != 32
            || !request_id
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(SignatureError::Malformed("i"));
        }
        let request_id =
            u128::from_str_radix(request_id, 16).map_err(|_| SignatureError::Malformed("i"))?;
        let hop = decimal(next("a")?)
            .and_then(|hop| u16::try_from(hop).ok())
            .ok_or(SignatureError::Malformed("a"))?;
        let service = next("s")?;
        let (service_name, version) = service
            .split_once('@')
            .filter(|(name, version)| {
                valid_name(name) && version.len() <= 128 && semver::Version::parse(version).is_ok()
            })
            .ok_or(SignatureError::Malformed("s"))?;
        let replica = next("r")?;
        if !valid_replica_id(replica) {
            return Err(SignatureError::Malformed("r"));
        }
        let target = match fields.next() {
            Some(Ok(("rt", route))) if valid_name(route) => Target::Route(route),
            Some(Ok(("m", middleware))) if valid_name(middleware) => Target::Middleware(middleware),
            Some(Ok(("rt" | "m", _))) => return Err(SignatureError::Malformed("rt or m")),
            Some(Err(error)) => return Err(error),
            _ => return Err(SignatureError::Malformed("fields out of order")),
        };
        let mut next = |key: &'static str| -> Result<&'a str, SignatureError> {
            match fields.next() {
                Some(Ok((name, value))) if name == key => Ok(value),
                Some(Err(error)) => Err(error),
                _ => Err(SignatureError::Malformed("fields out of order")),
            }
        };
        let listener = match next("l")? {
            "proxy" => Listener::Proxy,
            "proxy_tls" => Listener::ProxyTls,
            _ => return Err(SignatureError::Malformed("l")),
        };
        let client_ip = next("c")?
            .parse()
            .map_err(|_| SignatureError::Malformed("c"))?;
        let signed_headers = match fields.next() {
            None => "",
            Some(Ok(("h", _))) if matches!(target, Target::Middleware(_)) => {
                return Err(SignatureError::Malformed("h on a callback"));
            }
            Some(Ok(("h", names))) => {
                if !names.split(',').all(valid_header_name) {
                    return Err(SignatureError::Malformed("h"));
                }
                names
            }
            Some(Err(error)) => return Err(error),
            Some(Ok(_)) => return Err(SignatureError::Malformed("fields out of order")),
        };
        if fields.next().is_some() {
            return Err(SignatureError::Malformed("fields out of order"));
        }
        Ok(Self {
            prefix: prefix.as_bytes(),
            generation,
            signed_at,
            request_id,
            hop,
            service,
            service_name,
            version,
            replica,
            target,
            listener,
            client_ip,
            signed_headers,
            signature,
        })
    }

    fn signed_header_names(&self) -> impl Iterator<Item = &'a str> {
        let names = self.signed_headers;
        names.split(',').filter(move |_| !names.is_empty())
    }

    fn verified(&self) -> VerifiedGatewayRequest {
        VerifiedGatewayRequest {
            service: self.service_name.to_owned(),
            version: self.version.to_owned(),
            target: match self.target {
                Target::Route(route) => HopTarget::Route(route.to_owned()),
                Target::Middleware(middleware) => HopTarget::Middleware(middleware.to_owned()),
            },
            listener: self.listener,
            client_ip: self.client_ip,
            request_id: format!("{:032x}", self.request_id),
            hop: self.hop,
            signed_at: UNIX_EPOCH + Duration::from_secs(self.signed_at),
            key_generation: self.generation,
            signed_headers: self
                .signed_header_names()
                .map(|name| HeaderName::from_bytes(name.as_bytes()).expect("checked when parsed"))
                .collect(),
        }
    }
}

/// The text Vanguard signed: the received header bytes before `;sig=`, then one line each
/// for the method, the authority (the URI's, else `Host`), the path and query (axum's
/// `OriginalUri` inside a nested router), every value of every header in `h`, and the
/// body's SHA-256 on callbacks.
fn signed_text(
    value: &[u8],
    signature: &ParsedSignature<'_>,
    request: &Parts,
    callback_body: Option<&[u8]>,
) -> Vec<u8> {
    let authority = match request.uri.authority() {
        Some(authority) => authority.as_str().as_bytes(),
        None => request
            .headers
            .get(HOST)
            .map_or(&[][..], |host| host.as_bytes()),
    };
    let uri = request
        .extensions
        .get::<OriginalUri>()
        .map_or(&request.uri, |original| &original.0);
    let path = uri.path_and_query().map_or("/", |path| path.as_str());
    let mut text = Vec::with_capacity(value.len() + authority.len() + path.len() + 160);
    text.extend_from_slice(signature.prefix);
    for line in [
        request.method.as_str().as_bytes(),
        authority,
        path.as_bytes(),
    ] {
        text.push(b'\n');
        text.extend_from_slice(line);
    }
    for name in signature.signed_header_names() {
        for value in request.headers.get_all(name) {
            text.push(b'\n');
            text.extend_from_slice(name.as_bytes());
            text.push(b':');
            text.extend_from_slice(value.as_bytes());
        }
    }
    if let Some(body) = callback_body {
        text.push(b'\n');
        for byte in digest(&SHA256, body).as_ref() {
            text.push(HEX_DIGITS[usize::from(byte >> 4)]);
            text.push(HEX_DIGITS[usize::from(byte & 15)]);
        }
    }
    text
}

const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

/// A decimal number without a leading zero.
fn decimal(text: &str) -> Option<u64> {
    let digits = text.as_bytes();
    let valid = matches!(digits, [b'0'] | [b'1'..=b'9', ..])
        && digits.len() <= 20
        && digits.iter().all(u8::is_ascii_digit);
    valid.then(|| text.parse().ok()).flatten()
}

/// Admin's resource name rule: 1-128 bytes of `[A-Za-z0-9._~-]`, other than `.` and `..`.
fn valid_name(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && !matches!(value, "." | "..")
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._~-".contains(&byte))
}

/// Admin's replica ID rule: 1-128 bytes of `[A-Za-z0-9._:-]`, other than `.` and `..`.
fn valid_replica_id(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && !matches!(value, "." | "..")
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._:-".contains(&byte))
}

/// A lowercase header name token.
fn valid_header_name(name: &str) -> bool {
    !name.bytes().any(|byte| byte.is_ascii_uppercase())
        && HeaderName::from_bytes(name.as_bytes()).is_ok()
}

/// The request ID and hop of a refused request, for its log line, when the header carries
/// well-formed ones. Never the header value itself.
fn log_fields(request: &Parts) -> (String, String) {
    let value = request
        .headers
        .get(SIGNATURE_HEADER)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    let field = |key: &str, valid: fn(&str) -> bool| {
        value
            .split(';')
            .find_map(|field| field.strip_prefix(key))
            .filter(|found| valid(found))
            .unwrap_or("-")
            .to_owned()
    };
    (
        field("i=", |id| {
            id.len() == 32 && id.bytes().all(|byte| byte.is_ascii_hexdigit())
        }),
        field("a=", |hop| {
            (1..=5).contains(&hop.len()) && hop.bytes().all(|byte| byte.is_ascii_digit())
        }),
    )
}

/// Logs a refusal: `WrongService` at error level (a bug or a forgery), the rest at warn.
pub(crate) fn log_refusal(error: &SignatureError, request: &Parts) {
    let (request_id, hop) = log_fields(request);
    match error {
        SignatureError::WrongService { .. } => log::error!(
            "refused a request with a gateway signature for another service version: {error} (request_id {request_id}, hop {hop})"
        ),
        _ => log::warn!(
            "refused a request without a valid gateway signature: {error} (request_id {request_id}, hop {hop})"
        ),
    }
}

/// Verifies every request with [`GatewayVerifier::verify`]; answers `401` with an empty
/// body when it fails, without calling the service, and logs why.
#[derive(Clone)]
pub struct GatewaySignatureLayer {
    verifier: GatewayVerifier,
}

impl<S> Layer<S> for GatewaySignatureLayer {
    type Service = GatewaySignatureService<S>;

    fn layer(&self, service: S) -> Self::Service {
        GatewaySignatureService {
            verifier: self.verifier.clone(),
            service,
        }
    }
}

/// The service [`GatewaySignatureLayer`] produces. On success it inserts
/// [`VerifiedGatewayRequest`] into the request extensions.
#[derive(Clone)]
pub struct GatewaySignatureService<S> {
    verifier: GatewayVerifier,
    service: S,
}

impl<S, ReqBody, ResBody> Service<Request<ReqBody>> for GatewaySignatureService<S>
where
    S: Service<Request<ReqBody>, Response = Response<ResBody>> + Clone + Send + 'static,
    S::Future: Send,
    ReqBody: Send + 'static,
    ResBody: Default,
{
    type Response = Response<ResBody>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Response<ResBody>, S::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.service.poll_ready(cx)
    }

    fn call(&mut self, request: Request<ReqBody>) -> Self::Future {
        // The ready service handles this request; a fresh clone waits for the next one.
        let clone = self.service.clone();
        let mut service = std::mem::replace(&mut self.service, clone);
        let verifier = self.verifier.clone();
        Box::pin(async move {
            let (mut parts, body) = request.into_parts();
            match verifier.verify(&parts).await {
                Ok(verified) => {
                    parts.extensions.insert(verified);
                    service.call(Request::from_parts(parts, body)).await
                }
                Err(error) => {
                    log_refusal(&error, &parts);
                    let mut response = Response::new(ResBody::default());
                    *response.status_mut() = StatusCode::UNAUTHORIZED;
                    Ok(response)
                }
            }
        })
    }
}

#[cfg(test)]
mod tests;
