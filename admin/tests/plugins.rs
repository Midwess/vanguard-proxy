//! Plugin collections through the real admin listener. Needs a migrated test database.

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
async fn creates_normalized_plugins_per_scope() -> TestResult {
    with_admin(async |admin| {
        let service = admin.service().await;
        let before = admin.revision().await;

        let (status, created) = admin
            .call(
                Method::POST,
                &format!("/services/{service}/plugins"),
                Some(json!({"name": "correlation-id"})),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "{created}");
        assert_eq!(created["name"], "correlation-id");
        assert_eq!(created["enabled"], true);
        assert_eq!(created["route"], Value::Null);
        assert_eq!(
            created["config"],
            json!({"header_name": "Kong-Request-ID", "generator": "uuid#counter", "echo_downstream": false})
        );
        assert_eq!(admin.revision().await, before + 1);

        let (status, route_plugin) = admin
            .call(
                Method::POST,
                &format!("/services/{service}/routes/checkout/plugins"),
                Some(json!({"name": "correlation-id", "config": {"echo_downstream": true}})),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "{route_plugin}");
        assert!(route_plugin["route"]["id"].is_string());
        assert_eq!(route_plugin["config"]["echo_downstream"], true);

        let (status, list) = admin
            .call(Method::GET, &format!("/services/{service}/plugins"), None)
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(list["data"].as_array().map(Vec::len), Some(1), "{list}");
        assert_eq!(list["data"][0]["id"], created["id"]);

        let (status, list) = admin
            .call(
                Method::GET,
                &format!("/services/{service}/routes/checkout/plugins"),
                None,
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(list["data"].as_array().map(Vec::len), Some(1), "{list}");
        assert_eq!(list["data"][0]["id"], route_plugin["id"]);
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn rejected_writes_leave_the_revision_unchanged() -> TestResult {
    with_admin(async |admin| {
        let service = admin.service().await;
        let path = format!("/services/{service}/plugins");
        let (status, _) = admin
            .call(Method::POST, &path, Some(json!({"name": "correlation-id"})))
            .await;
        assert_eq!(status, StatusCode::CREATED);
        let before = admin.revision().await;

        for (body, expected) in [
            (json!({"name": "correlation-id"}), StatusCode::CONFLICT),
            (json!({"name": "grpc-web"}), StatusCode::BAD_REQUEST),
            (
                json!({"name": "request-size-limiting", "config": {"allowed_payload_size": -1}}),
                StatusCode::BAD_REQUEST,
            ),
            (
                json!({"name": "request-size-limiting", "priority": 1}),
                StatusCode::BAD_REQUEST,
            ),
        ] {
            let (status, response) = admin.call(Method::POST, &path, Some(body.clone())).await;
            assert_eq!(status, expected, "{body} -> {response}");
            assert!(response["message"].is_string(), "{response}");
        }
        let (status, _) = admin
            .call(
                Method::POST,
                &format!("/services/{service}/routes/missing/plugins"),
                Some(json!({"name": "correlation-id"})),
            )
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(admin.revision().await, before);
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn patches_merge_config_and_deletes_are_idempotent() -> TestResult {
    with_admin(async |admin| {
        let service = admin.service().await;
        let (_, created) = admin
            .call(
                Method::POST,
                &format!("/services/{service}/plugins"),
                Some(json!({"name": "request-size-limiting", "config": {"allowed_payload_size": 5}})),
            )
            .await;
        let path = format!("/plugins/{}", created["id"].as_str().expect("id"));

        let (status, patched) = admin
            .call(
                Method::PATCH,
                &path,
                Some(json!({"config": {"size_unit": "kilobytes"}, "enabled": false})),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{patched}");
        assert_eq!(
            patched["config"],
            json!({"allowed_payload_size": 5, "size_unit": "kilobytes", "require_content_length": false})
        );
        assert_eq!(patched["enabled"], false);

        for body in [
            json!({"name": "correlation-id"}),
            json!({"config": {"size_unit": "gigabytes"}}),
            json!({"config": {"unknown": 1}}),
        ] {
            let (status, response) = admin.call(Method::PATCH, &path, Some(body.clone())).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body} -> {response}");
        }
        let (_, unchanged) = admin.call(Method::GET, &path, None).await;
        assert_eq!(unchanged["config"], patched["config"]);

        let before = admin.revision().await;
        assert_eq!(admin.call(Method::DELETE, &path, None).await.0, StatusCode::NO_CONTENT);
        assert_eq!(admin.revision().await, before + 1);
        assert_eq!(admin.call(Method::DELETE, &path, None).await.0, StatusCode::NO_CONTENT);
        assert_eq!(admin.revision().await, before + 1);
        assert_eq!(admin.call(Method::GET, &path, None).await.0, StatusCode::NOT_FOUND);
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn route_plugins_follow_their_route() -> TestResult {
    with_admin(async |admin| {
        let service = admin.service().await;
        let (_, plugin) = admin
            .call(
                Method::POST,
                &format!("/services/{service}/routes/refunds/plugins"),
                Some(json!({"name": "correlation-id"})),
            )
            .await;
        let path = format!("/plugins/{}", plugin["id"].as_str().expect("id"));

        // Re-registering the same routes keeps route IDs, so the plugin stays.
        let routes = json!({"routes": [{"name": "checkout"}, {"name": "refunds"}]});
        let (status, _) = admin
            .call(Method::PUT, &format!("/services/{service}"), Some(routes))
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(admin.call(Method::GET, &path, None).await.0, StatusCode::OK);

        // Dropping the route drops its plugins.
        let routes = json!({"routes": [{"name": "checkout"}]});
        admin
            .call(Method::PUT, &format!("/services/{service}"), Some(routes))
            .await;
        assert_eq!(
            admin.call(Method::GET, &path, None).await.0,
            StatusCode::NOT_FOUND
        );
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn service_bodies_no_longer_accept_plugins() -> TestResult {
    with_admin(async |admin| {
        let service = admin.service().await;
        let (status, body) = admin
            .call(
                Method::PUT,
                &format!("/services/{service}"),
                Some(json!({"plugins": ["correlation-id"], "routes": []})),
            )
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn disabled_plugins_stay_out_of_the_routing_snapshot() -> TestResult {
    use vanguard_postgres::routing::{Reader, SnapshotRows};

    let config = vanguard_config::DatabaseConfig::from_env()?;
    with_admin(async |admin| {
        let service = admin.service().await;
        let (status, created) = admin
            .call(
                Method::POST,
                &format!("/services/{service}/plugins"),
                Some(json!({"name": "correlation-id", "enabled": false})),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "{created}");
        let id = created["id"].as_str().expect("id").to_owned();
        let reader = Reader::connect(&config).await.expect("reader");
        let loaded = |rows: Option<SnapshotRows>| {
            rows.expect("snapshot")
                .plugins
                .iter()
                .any(|plugin| plugin.id == id)
        };
        assert!(!loaded(reader.load(None).await.expect("load")));

        let (status, _) = admin
            .call(
                Method::PATCH,
                &format!("/plugins/{id}"),
                Some(json!({"enabled": true})),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert!(loaded(reader.load(None).await.expect("load")));
    })
    .await
}
