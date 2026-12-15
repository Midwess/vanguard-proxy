//! Route and service forwarding settings through the real admin listener.

use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, StatusCode, body::Bytes, client::conn::http1};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::{env, error::Error, net::SocketAddr};
use tokio::{
    net::{TcpListener, TcpStream},
    task::LocalSet,
};
use tokio_util::sync::CancellationToken;

type TestResult = Result<(), Box<dyn Error>>;

struct Admin {
    addr: SocketAddr,
}

impl Admin {
    async fn call(&self, method: Method, path: &str, body: Option<Value>) -> (StatusCode, Value) {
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
        let body = match body {
            Some(body) => {
                request = request.header("content-type", "application/json");
                Bytes::from(body.to_string())
            }
            None => Bytes::new(),
        };
        let response = sender
            .send_request(request.body(Full::new(body)).expect("request"))
            .await
            .expect("response");
        let status = response.status();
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
        (status, json)
    }

    async fn revision(&self) -> i64 {
        let (status, body) = self.call(Method::GET, "/config/revision", None).await;
        assert_eq!(status, StatusCode::OK);
        body["revision"].as_i64().expect("revision")
    }

    /// Registers a uniquely named service with routes `checkout` and `refunds`.
    async fn service(&self) -> String {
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

/// The configuration revision is database-wide; tests that assert on it take turns.
static REVISION: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Serves the admin API on an ephemeral port for the duration of `test`.
async fn with_admin(test: impl AsyncFnOnce(&Admin)) -> TestResult {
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

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn routes_store_forwarding_settings_with_defaults() -> TestResult {
    with_admin(async |admin| {
        let service = admin.service().await;
        let (status, route) = admin
            .call(
                Method::GET,
                &format!("/services/{service}/routes/checkout"),
                None,
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(route["strip_path"], false);
        assert_eq!(route["preserve_host"], false);
        assert_eq!(route["listeners"], json!([]));

        let (status, route) = admin
            .call(
                Method::PATCH,
                &format!("/services/{service}/routes/checkout"),
                Some(json!({"strip_path": true, "preserve_host": true, "listeners": ["proxy"]})),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{route}");
        assert_eq!(route["strip_path"], true);
        assert_eq!(route["preserve_host"], true);
        assert_eq!(route["listeners"], json!(["proxy"]));

        let (status, routes) = admin
            .call(Method::GET, &format!("/services/{service}/routes"), None)
            .await;
        assert_eq!(status, StatusCode::OK);
        let checkout = routes["data"]
            .as_array()
            .unwrap()
            .iter()
            .find(|route| route["name"] == "checkout")
            .unwrap()
            .clone();
        assert_eq!(checkout["listeners"], json!(["proxy"]));

        let before = admin.revision().await;
        for listeners in [json!(["public"]), json!(["proxy", "proxy"]), json!("proxy")] {
            let (status, body) = admin
                .call(
                    Method::PATCH,
                    &format!("/services/{service}/routes/checkout"),
                    Some(json!({ "listeners": listeners })),
                )
                .await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{listeners} -> {body}");
        }
        assert_eq!(admin.revision().await, before);
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn services_store_retries_and_timeouts_with_kong_defaults() -> TestResult {
    with_admin(async |admin| {
        let service = admin.service().await;
        let (_, body) = admin
            .call(Method::GET, &format!("/services/{service}"), None)
            .await;
        assert_eq!(body["retries"], 5);
        assert_eq!(body["connect_timeout_ms"], 60000);
        assert_eq!(body["write_timeout_ms"], 60000);
        assert_eq!(body["read_timeout_ms"], 60000);

        let before = admin.revision().await;
        let (status, body) = admin
            .call(
                Method::PATCH,
                &format!("/services/{service}"),
                Some(json!({"retries": 0, "read_timeout_ms": 1500})),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["retries"], 0);
        assert_eq!(body["read_timeout_ms"], 1500);
        assert_eq!(body["connect_timeout_ms"], 60000);
        assert_eq!(admin.revision().await, before + 1);

        // PUT replaces the whole service, so omitted settings return to their defaults.
        let (status, body) = admin
            .call(
                Method::PUT,
                &format!("/services/{service}"),
                Some(json!({"routes": [{"name": "checkout"}], "connect_timeout_ms": 250})),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["connect_timeout_ms"], 250);
        assert_eq!(body["retries"], 5);
        assert_eq!(body["read_timeout_ms"], 60000);

        let before = admin.revision().await;
        for bad in [
            json!({"retries": -1}),
            json!({"retries": 32768}),
            json!({"connect_timeout_ms": 0}),
            json!({"read_timeout_ms": 2147483648_i64}),
            json!({"name": "renamed"}),
        ] {
            let (status, body) = admin
                .call(
                    Method::PATCH,
                    &format!("/services/{service}"),
                    Some(bad.clone()),
                )
                .await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{bad} -> {body}");
        }
        assert_eq!(admin.revision().await, before);
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn strip_prefix_must_be_a_leading_part_of_the_path_prefix() -> TestResult {
    with_admin(async |admin| {
        let service = admin.service().await;
        let path = format!("/services/{service}/routes/checkout");
        let (status, route) = admin
            .call(
                Method::PATCH,
                &path,
                Some(json!({"path_prefix": "/api/orders.v1.Orders/", "strip_prefix": "/api"})),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{route}");
        assert_eq!(route["strip_prefix"], "/api");

        for bad in [
            json!({"strip_prefix": "/other"}),
            json!({"strip_prefix": "api"}),
            json!({"strip_prefix": "/"}),
            json!({"strip_prefix": "/api", "strip_path": true}),
        ] {
            let (status, body) = admin.call(Method::PATCH, &path, Some(bad.clone())).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{bad} -> {body}");
        }
    })
    .await
}
