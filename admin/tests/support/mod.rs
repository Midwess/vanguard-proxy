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

    /// Registers a uniquely named service with routes `checkout` and `refunds`.
    pub async fn service(&self) -> String {
        let name = format!("svc-{}", ulid::Ulid::generate().to_string().to_lowercase());
        let (status, body) = self
            .call(
                Method::PUT,
                &format!("/services/{name}"),
                Some(json!({"routes": [{"name": "checkout"}, {"name": "refunds"}]})),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        name
    }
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
    env::var("DATABASE_URL")?;
    let _turn = REVISION.lock().await;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let admin = Admin {
        addr: listener.local_addr()?,
    };
    let stop = CancellationToken::new();
    LocalSet::new()
        .run_until(async {
            let serving = tokio::task::spawn_local(vanguard_admin::serve(listener, stop.clone()));
            test(&admin).await;
            stop.cancel();
            serving.await.expect("admin task")?;
            Ok(())
        })
        .await
}
