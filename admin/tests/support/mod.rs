//! The admin API on an ephemeral port, shared by the admin integration tests.
#![allow(dead_code)]

pub mod cloudflare;

use http_body_util::{BodyExt, Full};
use hyper::{HeaderMap, Method, Request, StatusCode, body::Bytes, client::conn::http1};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::{env, error::Error, net::SocketAddr};
use tokio::{
    net::{TcpListener, TcpStream},
    task::LocalSet,
};
use tokio_util::sync::CancellationToken;

pub type TestResult = Result<(), Box<dyn Error>>;

pub struct Admin {
    pub addr: SocketAddr,
}

impl Admin {
    pub async fn call(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let (status, _, json) = self.request(method, path, &[], body).await;
        (status, json)
    }

    /// Like `call`, with extra request headers and the response headers.
    pub async fn request(
        &self,
        method: Method,
        path: &str,
        headers: &[(&str, &str)],
        body: Option<Value>,
    ) -> (StatusCode, HeaderMap, Value) {
        self.send(method, path, headers, body.map(|body| body.to_string()))
            .await
    }

    /// Sends `body` as-is with a JSON content type, for malformed request bodies.
    pub async fn request_raw(
        &self,
        method: Method,
        path: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> (StatusCode, HeaderMap, Value) {
        self.send(method, path, headers, Some(body.to_owned()))
            .await
    }

    async fn send(
        &self,
        method: Method,
        path: &str,
        headers: &[(&str, &str)],
        body: Option<String>,
    ) -> (StatusCode, HeaderMap, Value) {
        let stream = TcpStream::connect(self.addr)
            .await
            .expect("admin reachable");
        let (mut sender, connection) = http1::handshake(TokioIo::new(stream))
            .await
            .expect("handshake");
        tokio::task::spawn_local(connection);
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header("host", "admin");
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let body = match body {
            Some(body) => {
                request = request.header("content-type", "application/json");
                Bytes::from(body)
            }
            None => Bytes::new(),
        };
        let response = sender
            .send_request(request.body(Full::new(body)).expect("request"))
            .await
            .expect("response");
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("body")
            .to_bytes();
        let json = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes).expect("JSON body")
        };
        (status, headers, json)
    }

    pub async fn revision(&self) -> i64 {
        let (status, body) = self.call(Method::GET, "/config/revision", None).await;
        assert_eq!(status, StatusCode::OK);
        body["revision"].as_i64().expect("revision")
    }

    /// Sends a startup registration of `replica` (URL-backed) at `version` with `rules`,
    /// in replica groups `groups`.
    pub async fn register(
        &self,
        service: &str,
        replica: &str,
        version: &str,
        rules: Value,
        groups: &[&str],
    ) -> (StatusCode, Value) {
        self.call(
            Method::PUT,
            &format!("/services/{service}/replicas/{replica}"),
            Some(json!({
                "version": version,
                "rules": rules,
                "replica": {"detect_ip": false, "url": "http://replica.internal:8080/", "groups": groups},
            })),
        )
        .await
    }

    /// Registers a uniquely named service at [`VERSION`] with [`rules`]: routes `checkout`
    /// and `refunds`, each with replica group `primary`. The registering replica is removed
    /// again, so the service starts with no replicas.
    pub async fn service(&self) -> String {
        let name = unique("svc");
        let bootstrap = format!("{name}-bootstrap");
        let (status, body) = self
            .register(&name, &bootstrap, VERSION, rules(), &[])
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["status"], "current", "{body}");
        let (status, body) = self
            .call(
                Method::DELETE,
                &format!("/services/{name}/replicas/{bootstrap}"),
                None,
            )
            .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
        name
    }
}

/// The version [`Admin::service`] registers.
pub const VERSION: &str = "1.0.0";

/// The rules [`Admin::service`] registers.
pub fn rules() -> Value {
    json!({"routes": [
        {"name": "checkout", "replica_groups": [{"name": "primary"}]},
        {"name": "refunds", "replica_groups": [{"name": "primary"}]},
    ]})
}

/// A startup registration body at [`VERSION`] with [`rules`] for `replica`.
pub fn registration(replica: Value) -> Value {
    json!({"version": VERSION, "rules": rules(), "replica": replica})
}

/// A name no earlier run used, such as a service name.
pub fn unique(prefix: &str) -> String {
    format!(
        "{prefix}-{}",
        ulid::Ulid::generate().to_string().to_lowercase()
    )
}

/// The configuration revision and the managed domain list are database-wide; tests that
/// depend on either take turns.
pub static REVISION: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Serves the admin API, with managed TLS maintenance, for the duration of `test`.
pub async fn with_admin_tls(
    managed: vanguard_config::ManagedTlsConfig,
    options: vanguard_admin::acme::MaintenanceOptions,
    test: impl AsyncFnOnce(&Admin),
) -> TestResult {
    env::var("DATABASE_URL")?;
    let _turn = REVISION.lock().await;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let admin = Admin {
        addr: listener.local_addr()?,
    };
    let stop = CancellationToken::new();
    let serving_stop = stop.clone();
    let database = vanguard_config::DatabaseConfig::from_env()?;
    LocalSet::new()
        .run_until(async {
            let serving = tokio::task::spawn_local(async move {
                vanguard_admin::serve_with(
                    listener,
                    serving_stop,
                    &database,
                    Some((managed, options)),
                )
                .await
            });
            test(&admin).await;
            stop.cancel();
            serving.await.expect("admin task")?;
            Ok(())
        })
        .await
}

/// Serves the admin API on an ephemeral port for the duration of `test`.
pub async fn with_admin(test: impl AsyncFnOnce(&Admin)) -> TestResult {
    with_admin_settings(false, test).await
}

/// Serves admin with an explicit development flag without changing the test process environment.
pub async fn with_admin_settings(development: bool, test: impl AsyncFnOnce(&Admin)) -> TestResult {
    env::var("DATABASE_URL")?;
    let _turn = REVISION.lock().await;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let admin = Admin {
        addr: listener.local_addr()?,
    };
    let stop = CancellationToken::new();
    let serving_stop = stop.clone();
    LocalSet::new()
        .run_until(async {
            let serving = tokio::task::spawn_local(async move {
                if development {
                    vanguard_admin::serve_with_gateway(
                        listener,
                        serving_stop,
                        vanguard_admin::GatewayDetails {
                            id: vanguard_postgres::new_id(),
                            endpoints: Vec::new(),
                            development,
                        },
                        None,
                    )
                    .await
                } else {
                    vanguard_admin::serve(listener, serving_stop).await
                }
            });
            test(&admin).await;
            stop.cancel();
            serving.await.expect("admin task")?;
            Ok(())
        })
        .await
}
