//! A typed client for Vanguard's private admin API. Callers never write admin requests.

use http_body_util::{BodyExt, Full};
use hyper::{
    Method, Request, StatusCode, Uri,
    body::Bytes,
    header::{CONTENT_TYPE, HeaderValue},
};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::TokioExecutor,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;

/// The request header that carries the client's replica ID.
pub const REPLICA_ID_HEADER: &str = "vanguard-replica-id";

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid admin URL: {0}")]
    InvalidUrl(String),
    #[error(
        "invalid replica ID {0:?}: expected 1 to 128 characters of A-Z, a-z, 0-9, '.', '_', ':' or '-', other than \".\" and \"..\""
    )]
    InvalidReplicaId(String),
    /// A service version that is not SemVer 2.0.0, or is longer than 128 bytes. Nothing
    /// was sent.
    #[error("invalid service version: {0}")]
    InvalidVersion(String),
    #[error("admin request failed: {0}")]
    Transport(String),
    /// The admin API answered with an error; `message` is its explanation.
    #[error("admin API answered {status}: {message}")]
    Rejected { status: StatusCode, message: String },
    #[error("unexpected admin response: {0}")]
    Response(String),
}

pub type Result<T> = std::result::Result<T, Error>;

/// A connection to the admin API, such as `http://vanguard-admin:8001`, on behalf of one
/// app instance.
#[derive(Clone)]
pub struct AdminClient {
    base: String,
    replica_id: Box<str>,
    /// Built once from the validated ID; cloning shares its bytes.
    replica_header: HeaderValue,
    client: Client<HttpConnector, Full<Bytes>>,
}

impl AdminClient {
    /// `replica_id` names this app instance under every service it registers, for example
    /// `RAILWAY_REPLICA_ID` or the pod name: 1 to 128 characters of `[A-Za-z0-9._:-]`,
    /// other than `.` and `..`. It is validated here, after the URL; nothing is sent.
    pub fn new(admin_url: &str, replica_id: &str) -> Result<Self> {
        let base = admin_url.trim_end_matches('/').to_owned();
        let uri: Uri = base
            .parse()
            .map_err(|_| Error::InvalidUrl(admin_url.to_owned()))?;
        if uri.scheme_str() != Some("http") || uri.authority().is_none() {
            return Err(Error::InvalidUrl(admin_url.to_owned()));
        }
        let invalid = || Error::InvalidReplicaId(replica_id.to_owned());
        if !valid_replica_id(replica_id) {
            return Err(invalid());
        }
        let replica_header = HeaderValue::from_str(replica_id).map_err(|_| invalid())?;
        Ok(Self {
            base,
            replica_id: replica_id.into(),
            replica_header,
            client: Client::builder(TokioExecutor::new()).build_http(),
        })
    }

    /// The replica ID this client registers and identifies itself with.
    pub fn replica_id(&self) -> &str {
        &self.replica_id
    }

    /// Registers this instance's replica of `service`, running `version`, with the version's
    /// complete `rules`. Call it at every start, once per service the instance serves.
    ///
    /// `version` is the service version, SemVer 2.0.0 chosen by the app, normally
    /// `env!("CARGO_PKG_VERSION")` written in the app's binary crate. Vanguard stores the
    /// rules of a version the first time it sees them and never changes them, so raise the
    /// version whenever the rules change. The highest version with matching rules becomes
    /// the current version, whose rules Vanguard serves.
    ///
    /// Returns the replica's status. Only a `current` replica receives new requests. An
    /// `outdated` or `conflict` replica is still registered, so neither is an error; this
    /// method logs a warning or an error for them through `log`. A version that is not
    /// SemVer fails with [`Error::InvalidVersion`] before anything is sent, and rules that
    /// admin refuses fail with [`Error::Rejected`].
    pub async fn register(
        &self,
        service: &str,
        version: &str,
        rules: &ServiceRules,
        replica: &ReplicaDefinition,
    ) -> Result<Registration> {
        if !valid_version(version) {
            return Err(Error::InvalidVersion(version.to_owned()));
        }
        #[derive(Serialize)]
        struct Body<'a> {
            version: &'a str,
            rules: &'a ServiceRules,
            replica: &'a ReplicaDefinition,
        }
        let registration: Registration = self
            .call(
                Method::PUT,
                &format!("/services/{service}/replicas/{}", self.replica_id),
                Some(&Body {
                    version,
                    rules,
                    replica,
                }),
            )
            .await?;
        registration.log(service);
        Ok(registration)
    }

    pub async fn get_service(&self, name: &str) -> Result<Option<Service>> {
        self.optional(&format!("/services/{name}")).await
    }

    /// Removes the service with its routes, replicas, plugins, middleware binding, and every
    /// stored version. The next registration of any version becomes current.
    pub async fn delete_service(&self, name: &str) -> Result<()> {
        self.delete(&format!("/services/{name}")).await
    }

    /// Removes this instance's replica of `service`.
    pub async fn delete_replica(&self, service: &str) -> Result<()> {
        self.delete(&format!("/services/{service}/replicas/{}", self.replica_id))
            .await
    }

    /// Removes this instance from every service it is registered under. Call it during
    /// graceful shutdown. `Ok(false)` when admin had no registration for this replica ID.
    pub async fn deregister(&self) -> Result<bool> {
        let path = format!("/replicas/{}", self.replica_id);
        let (status, bytes) = self.send(Method::DELETE, &path, None::<&()>).await?;
        match status {
            StatusCode::NO_CONTENT => Ok(true),
            StatusCode::NOT_FOUND => Ok(false),
            status => Err(rejected(status, &bytes)),
        }
    }

    /// Binds the service to a middleware callback. The response carries a signing secret
    /// only when Vanguard generated one, which happens once.
    pub async fn put_middleware(
        &self,
        service: &str,
        binding: &MiddlewareDefinition,
    ) -> Result<MiddlewareBinding> {
        self.call(
            Method::PUT,
            &format!("/services/{service}/middleware"),
            Some(binding),
        )
        .await
    }

    /// Replaces the binding's signing secret and returns the new one, once.
    pub async fn rotate_middleware_secret(&self, service: &str) -> Result<SigningSecret> {
        #[derive(Deserialize)]
        struct Rotated {
            signing_secret: SigningSecret,
        }
        let rotated: Rotated = self
            .call(
                Method::POST,
                &format!("/services/{service}/middleware/secret"),
                None::<&()>,
            )
            .await?;
        Ok(rotated.signing_secret)
    }

    pub async fn delete_middleware(&self, service: &str) -> Result<()> {
        self.delete(&format!("/services/{service}/middleware"))
            .await
    }

    async fn call<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<&impl Serialize>,
    ) -> Result<T> {
        let (status, bytes) = self.send(method, path, body).await?;
        if !status.is_success() {
            return Err(rejected(status, &bytes));
        }
        serde_json::from_slice(&bytes).map_err(|error| Error::Response(error.to_string()))
    }

    async fn optional<T: DeserializeOwned>(&self, path: &str) -> Result<Option<T>> {
        let (status, bytes) = self.send(Method::GET, path, None::<&()>).await?;
        match status {
            StatusCode::NOT_FOUND => Ok(None),
            status if status.is_success() => serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|error| Error::Response(error.to_string())),
            status => Err(rejected(status, &bytes)),
        }
    }

    async fn delete(&self, path: &str) -> Result<()> {
        let (status, bytes) = self.send(Method::DELETE, path, None::<&()>).await?;
        if status.is_success() {
            Ok(())
        } else {
            Err(rejected(status, &bytes))
        }
    }

    async fn send(
        &self,
        method: Method,
        path: &str,
        body: Option<&impl Serialize>,
    ) -> Result<(StatusCode, Bytes)> {
        let mut request = Request::builder()
            .method(method)
            .uri(format!("{}{path}", self.base))
            .header(REPLICA_ID_HEADER, self.replica_header.clone());
        let body = match body {
            Some(body) => {
                request = request.header(CONTENT_TYPE, "application/json");
                Bytes::from(
                    serde_json::to_vec(body).map_err(|error| Error::Response(error.to_string()))?,
                )
            }
            None => Bytes::new(),
        };
        let request = request
            .body(Full::new(body))
            .map_err(|error| Error::InvalidUrl(error.to_string()))?;
        let response = self
            .client
            .request(request)
            .await
            .map_err(|error| Error::Transport(error.to_string()))?;
        let status = response.status();
        let bytes = response
            .into_body()
            .collect()
            .await
            .map_err(|error| Error::Transport(error.to_string()))?
            .to_bytes();
        Ok((status, bytes))
    }
}

/// 1 to 128 bytes of `[A-Za-z0-9._:-]`, excluding `.` and `..` (dot segments in a path).
/// Admin applies the same rule; this crate does not depend on admin, so it repeats it.
fn valid_replica_id(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && !matches!(value, "." | "..")
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
}

/// SemVer 2.0.0 and at most 128 bytes. Admin applies the same rule.
fn valid_version(value: &str) -> bool {
    value.len() <= 128 && semver::Version::parse(value).is_ok()
}

fn rejected(status: StatusCode, body: &[u8]) -> Error {
    let message = serde_json::from_slice::<Value>(body)
        .ok()
        .and_then(|body| body["message"].as_str().map(str::to_owned))
        .unwrap_or_else(|| String::from_utf8_lossy(body).into_owned());
    Error::Rejected { status, message }
}

/// A service version's complete rules: its routes, service plugins, and upstream limits.
/// The rules of a version never change once registered, so a build whose rules differ
/// must use a higher version.
#[derive(Clone, Debug, Default, Serialize)]
pub struct ServiceRules {
    pub routes: Vec<RouteDefinition>,
    /// Plugins for every route; a route plugin of the same name replaces one on its route.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub plugins: Vec<PluginDefinition>,
    /// Kong's default, 5, when `None`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retries: Option<u16>,
    /// 60000 when `None`, like the other timeouts.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connect_timeout_ms: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub write_timeout_ms: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub read_timeout_ms: Option<u32>,
}

/// A route, matched by host, path prefix, methods, headers, and caller group.
#[derive(Clone, Debug, Default, Serialize)]
pub struct RouteDefinition {
    pub name: String,
    pub priority: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path_prefix: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub methods: Vec<String>,
    #[serde(skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub headers: std::collections::BTreeMap<String, Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub caller_group_id: Option<String>,
    /// The route's replica groups. A replica joins every group named in its `groups`.
    pub replica_groups: Vec<ReplicaGroupDefinition>,
    /// Plugins for this route only; they replace service plugins of the same name.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub plugins: Vec<PluginDefinition>,
    pub strip_path: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub strip_prefix: Option<String>,
    pub preserve_host: bool,
    /// Listeners the route accepts. Empty means the internal listener only; list
    /// `ProxyTls` for a public route.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub listeners: Vec<Listener>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Listener {
    /// Cleartext HTTP/1.1 and h2c (`8000`), for internal callers.
    Proxy,
    /// TLS (`8443`), the public listener.
    ProxyTls,
}

#[derive(Clone, Debug, Serialize)]
pub struct ReplicaGroupDefinition {
    pub name: String,
    /// Higher tiers are used first.
    pub priority: i32,
}

/// A replica's destination and the groups it serves.
#[derive(Clone, Debug, Serialize)]
pub struct ReplicaDefinition {
    #[serde(flatten)]
    pub destination: ReplicaDestination,
    pub weight: i32,
    /// Replica group names. Each must be declared by a route in the registered rules; the
    /// replica joins that group on every route that declares it.
    pub groups: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(untagged)]
pub enum ReplicaDestination {
    /// A complete URL, such as `https://replica.internal:8443/`.
    Url {
        url: String,
        /// Always `false`: the URL host is dialed.
        detect_ip: bool,
    },
    /// Vanguard dials the address the registration came from, on `port`.
    DetectIp { port: u16, protocol: Protocol },
}

impl ReplicaDestination {
    pub fn url(url: impl Into<String>) -> Self {
        ReplicaDestination::Url {
            url: url.into(),
            detect_ip: false,
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Protocol {
    Http,
    Https,
    Grpc,
    Grpcs,
}

#[derive(Clone, Debug, Serialize)]
pub struct PluginDefinition {
    pub name: String,
    #[serde(skip_serializing_if = "Value::is_null")]
    pub config: Value,
    pub enabled: bool,
}

impl PluginDefinition {
    pub fn new(name: impl Into<String>, config: Value) -> Self {
        Self {
            name: name.into(),
            config,
            enabled: true,
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct MiddlewareDefinition {
    pub callback_url: String,
    pub timeout_ms: u32,
    /// Request headers copied into each callback, such as `authorization` and `cookie`.
    pub forward_headers: Vec<String>,
    /// Supply one when several middleware instances share the callback URL; otherwise
    /// Vanguard generates one when the binding is created.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signing_secret: Option<SigningSecret>,
}

/// A 32-byte or longer HMAC key, as hex on the wire.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SigningSecret(String);

impl SigningSecret {
    pub fn from_hex(hex: impl Into<String>) -> Self {
        Self(hex.into())
    }

    pub fn as_hex(&self) -> &str {
        &self.0
    }

    /// The key bytes, if the hex is well formed.
    pub fn bytes(&self) -> Option<Vec<u8>> {
        let (pairs, rest) = self.0.as_bytes().as_chunks::<2>();
        if !rest.is_empty() {
            return None;
        }
        let digit = |byte: u8| char::from(byte).to_digit(16);
        pairs
            .iter()
            .map(|&[high, low]| u8::try_from(digit(high)? << 4 | digit(low)?).ok())
            .collect()
    }
}

impl std::fmt::Debug for SigningSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SigningSecret(..)")
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct MiddlewareBinding {
    pub callback_url: String,
    pub timeout_ms: u32,
    pub forward_headers: Vec<String>,
    /// Present only in the response that generated it.
    pub signing_secret: Option<SigningSecret>,
}

/// What admin recorded for one startup registration.
#[derive(Clone, Debug, Deserialize)]
pub struct Registration {
    pub status: ReplicaStatus,
    /// The registered version in its stored form, without build metadata.
    pub version: String,
    /// The version whose rules Vanguard serves; `None` only when a new service's first
    /// version was rejected.
    pub current_version: Option<String>,
    /// Why the replica receives no new requests; absent for `current`.
    pub reason: Option<String>,
}

impl Registration {
    fn log(&self, service: &str) {
        let version = &self.version;
        let current = self.current_version.as_deref().unwrap_or("none");
        match self.status {
            ReplicaStatus::Current => {
                log::info!("registered {service} {version}, the current version");
            }
            ReplicaStatus::Outdated => log::warn!(
                "registered {service} {version} as outdated: version {current} is current, so this replica receives no new requests"
            ),
            ReplicaStatus::Conflict => log::error!(
                "registered {service} {version} in conflict, so this replica receives no requests: {}. Raise the service version whenever the rules change",
                self.reason
                    .as_deref()
                    .unwrap_or("its rules differ from the stored rules")
            ),
        }
    }
}

/// Whether a registered replica receives new requests.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplicaStatus {
    /// It runs the current version with the stored rules, and receives new requests.
    Current,
    /// It runs a lower version than the current one, and receives no new requests.
    Outdated,
    /// Its rules differ from the rules stored for its version, or its version was rejected
    /// or withdrawn. It receives no requests.
    Conflict,
}

/// A registered service with its current version's routes.
#[derive(Clone, Debug, Deserialize)]
pub struct Service {
    pub id: String,
    pub name: String,
    /// The version whose rules Vanguard serves.
    pub current_version: Option<String>,
    pub routes: Vec<Route>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Route {
    pub id: String,
    pub name: String,
    pub listeners: Vec<Listener>,
    pub replica_groups: Vec<ReplicaGroup>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ReplicaGroup {
    pub id: String,
    pub name: String,
    pub priority: i32,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_route_without_listeners_leaves_them_to_the_internal_default() {
        let route = RouteDefinition {
            name: "orders".into(),
            ..RouteDefinition::default()
        };
        let body = serde_json::to_value(&route).unwrap();
        assert!(body.get("listeners").is_none(), "{body}");
        assert_eq!(body["replica_groups"], json!([]));
        let public = RouteDefinition {
            listeners: vec![Listener::Proxy, Listener::ProxyTls],
            ..route
        };
        assert_eq!(
            serde_json::to_value(&public).unwrap()["listeners"],
            json!(["proxy", "proxy_tls"])
        );
    }

    #[test]
    fn registrations_carry_their_status() {
        let current: Registration = serde_json::from_value(
            json!({"status": "current", "version": "1.5.0", "current_version": "1.5.0"}),
        )
        .unwrap();
        assert_eq!(current.status, ReplicaStatus::Current);
        assert_eq!(current.reason, None);
        let outdated: Registration = serde_json::from_value(json!({
            "status": "outdated", "version": "1.4.0", "current_version": "1.5.0",
            "reason": "version 1.5.0 is current; this replica receives no new requests",
        }))
        .unwrap();
        assert_eq!(outdated.status, ReplicaStatus::Outdated);
        assert_eq!(outdated.current_version.as_deref(), Some("1.5.0"));
        let conflict: Registration = serde_json::from_value(
            json!({"status": "conflict", "version": "1.0.0", "current_version": null, "reason": "x"}),
        )
        .unwrap();
        assert_eq!(conflict.status, ReplicaStatus::Conflict);
        assert_eq!(conflict.current_version, None);
        assert!(
            serde_json::from_value::<Registration>(
                json!({"status": "draining", "version": "1.0.0", "current_version": null})
            )
            .is_err()
        );
    }

    #[test]
    fn versions_are_semver_of_at_most_128_bytes() {
        for version in ["1.0.0", "1.4.0-rc.1", "1.4.0+build.7", "0.0.0"] {
            assert!(valid_version(version), "{version}");
        }
        let longest = format!("1.0.0-{}", "a".repeat(122));
        assert!(valid_version(&longest));
        for version in [
            "latest",
            "1.2",
            "v1.2.0",
            "01.2.0",
            "",
            &format!("{longest}a"),
        ] {
            assert!(!valid_version(version), "{version}");
        }
    }
}
