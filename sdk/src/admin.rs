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

    /// Registers or replaces a service and all of its routes in one transaction.
    pub async fn put_service(&self, name: &str, service: &ServiceDefinition) -> Result<Service> {
        self.call(Method::PUT, &format!("/services/{name}"), Some(service))
            .await
    }

    pub async fn get_service(&self, name: &str) -> Result<Option<Service>> {
        self.optional(&format!("/services/{name}")).await
    }

    /// Removes the service with its routes, replicas, plugins, and middleware binding.
    pub async fn delete_service(&self, name: &str) -> Result<()> {
        self.delete(&format!("/services/{name}")).await
    }

    /// Registers or replaces this instance's replica of `service`, under the client's
    /// replica ID.
    pub async fn put_replica(&self, service: &str, replica: &ReplicaDefinition) -> Result<Value> {
        self.call(
            Method::PUT,
            &format!("/services/{service}/replicas/{}", self.replica_id),
            Some(replica),
        )
        .await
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

    /// Enables a built-in plugin for the whole service, or for one of its routes.
    pub async fn add_plugin(
        &self,
        service: &str,
        route: Option<&str>,
        plugin: &PluginDefinition,
    ) -> Result<Value> {
        let path = match route {
            Some(route) => format!("/services/{service}/routes/{route}/plugins"),
            None => format!("/services/{service}/plugins"),
        };
        self.call(Method::POST, &path, Some(plugin)).await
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

fn rejected(status: StatusCode, body: &[u8]) -> Error {
    let message = serde_json::from_slice::<Value>(body)
        .ok()
        .and_then(|body| body["message"].as_str().map(str::to_owned))
        .unwrap_or_else(|| String::from_utf8_lossy(body).into_owned());
    Error::Rejected { status, message }
}

/// A service and its complete route list.
#[derive(Clone, Debug, Default, Serialize)]
pub struct ServiceDefinition {
    pub routes: Vec<RouteDefinition>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retries: Option<u16>,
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
    /// `None` keeps the route's existing groups; an empty list removes them.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replica_groups: Option<Vec<ReplicaGroupDefinition>>,
    pub strip_path: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub strip_prefix: Option<String>,
    pub preserve_host: bool,
    /// Listeners the route accepts; empty accepts every listener.
    pub listeners: Vec<Listener>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Listener {
    /// Cleartext HTTP/1.1 and h2c (`8000`).
    Proxy,
    /// TLS (`8443`).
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
    /// Replica group IDs from [`Service::group_id`].
    pub group_ids: Vec<String>,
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

/// A registered service with the IDs its replicas reference.
#[derive(Clone, Debug, Deserialize)]
pub struct Service {
    pub id: String,
    pub name: String,
    pub routes: Vec<Route>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Route {
    pub id: String,
    pub name: String,
    pub replica_groups: Vec<ReplicaGroup>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ReplicaGroup {
    pub id: String,
    pub name: String,
    pub priority: i32,
}

impl Service {
    /// The ID of `group` on `route`, for [`ReplicaDefinition::group_ids`].
    pub fn group_id(&self, route: &str, group: &str) -> Option<&str> {
        self.routes
            .iter()
            .find(|candidate| candidate.name == route)?
            .replica_groups
            .iter()
            .find(|candidate| candidate.name == group)
            .map(|group| group.id.as_str())
    }
}
