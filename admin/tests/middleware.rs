//! Middleware bindings through the real admin listener. Needs a migrated test database.

mod support;

use hyper::{Method, StatusCode};
use sea_orm::EntityTrait;
use serde_json::{Value, json};
use support::{Admin, TestResult, with_admin};
use vanguard_postgres::models::middleware_bindings;

fn is_secret(value: &Value) -> bool {
    value.as_str().is_some_and(|secret| {
        secret.len() == 64 && secret.bytes().all(|byte| byte.is_ascii_hexdigit())
    })
}

/// The stored secret, read the way the proxy reads it.
async fn stored_secret(admin: &Admin, service: &str) -> Option<Vec<u8>> {
    let (_, definition) = admin
        .call(Method::GET, &format!("/services/{service}"), None)
        .await;
    let id = definition["id"].as_str().expect("service id").to_owned();
    let config = vanguard_config::DatabaseConfig::from_env().expect("database config");
    let db = vanguard_postgres::connect(&config).await.expect("database");
    middleware_bindings::Entity::find_by_id(id)
        .one(&db)
        .await
        .expect("query")
        .expect("binding")
        .signing_secret
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn a_new_binding_returns_its_generated_secret_once() -> TestResult {
    with_admin(async |admin| {
        let service = admin.service().await;
        let path = format!("/services/{service}/middleware");
        let before = admin.revision().await;
        let (status, created) = admin
            .call(
                Method::PUT,
                &path,
                Some(json!({"callback_url": "http://auth.internal:9000/vanguard"})),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{created}");
        assert!(is_secret(&created["signing_secret"]), "{created}");
        assert_eq!(created["timeout_ms"], 1_000);
        assert_eq!(created["forward_headers"], json!([]));
        assert_eq!(admin.revision().await, before + 1);
        let secret = stored_secret(admin, &service).await.expect("a secret");
        assert_eq!(secret.len(), 32);

        // Reading or registering again never reveals or replaces it.
        let (_, read) = admin.call(Method::GET, &path, None).await;
        assert_eq!(read["callback_url"], "http://auth.internal:9000/vanguard");
        assert!(read.get("signing_secret").is_none(), "{read}");
        let (status, again) = admin
            .call(
                Method::PUT,
                &path,
                Some(json!({"callback_url": "http://auth.internal:9000/vanguard"})),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert!(again.get("signing_secret").is_none(), "{again}");
        assert_eq!(stored_secret(admin, &service).await, Some(secret));
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn a_caller_supplied_secret_is_stored_and_never_returned() -> TestResult {
    with_admin(async |admin| {
        let service = admin.service().await;
        let path = format!("/services/{service}/middleware");
        let secret = "ab".repeat(32);
        let (status, created) = admin
            .call(
                Method::PUT,
                &path,
                Some(json!({
                    "callback_url": "https://auth.internal/vanguard",
                    "signing_secret": secret,
                    "timeout_ms": 250,
                    "forward_headers": ["Authorization", "cookie"],
                })),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{created}");
        assert!(created.get("signing_secret").is_none(), "{created}");
        assert_eq!(created["timeout_ms"], 250);
        assert_eq!(
            created["forward_headers"],
            json!(["authorization", "cookie"])
        );
        assert_eq!(stored_secret(admin, &service).await, Some(vec![0xab; 32]));
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn rotation_replaces_the_secret_and_returns_it_once() -> TestResult {
    with_admin(async |admin| {
        let service = admin.service().await;
        let path = format!("/services/{service}/middleware");
        let (status, _) = admin
            .call(Method::POST, &format!("{path}/secret"), None)
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "no binding yet");

        let (_, created) = admin
            .call(
                Method::PUT,
                &path,
                Some(json!({"callback_url": "http://auth.internal/"})),
            )
            .await;
        let before = admin.revision().await;
        let (status, rotated) = admin
            .call(Method::POST, &format!("{path}/secret"), None)
            .await;
        assert_eq!(status, StatusCode::OK, "{rotated}");
        assert!(is_secret(&rotated["signing_secret"]), "{rotated}");
        assert_ne!(rotated["signing_secret"], created["signing_secret"]);
        assert_eq!(admin.revision().await, before + 1);
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn patch_changes_settings_but_not_the_secret() -> TestResult {
    with_admin(async |admin| {
        let service = admin.service().await;
        let path = format!("/services/{service}/middleware");
        admin
            .call(
                Method::PUT,
                &path,
                Some(json!({"callback_url": "http://auth.internal/"})),
            )
            .await;
        let secret = stored_secret(admin, &service).await;
        let (status, patched) = admin
            .call(
                Method::PATCH,
                &path,
                Some(json!({"timeout_ms": 500, "forward_headers": ["x-api-key"]})),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{patched}");
        assert_eq!(patched["callback_url"], "http://auth.internal/");
        assert_eq!(patched["timeout_ms"], 500);
        assert_eq!(patched["forward_headers"], json!(["x-api-key"]));
        assert!(patched.get("signing_secret").is_none());
        assert_eq!(stored_secret(admin, &service).await, secret);
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn rejects_invalid_settings() -> TestResult {
    with_admin(async |admin| {
        let service = admin.service().await;
        let path = format!("/services/{service}/middleware");
        for body in [
            json!({"callback_url": "ftp://auth.internal/"}),
            json!({"callback_url": "http://auth.internal/", "timeout_ms": 0}),
            json!({"callback_url": "http://auth.internal/", "timeout_ms": 600_001}),
            json!({"callback_url": "http://auth.internal/", "forward_headers": ["bad header"]}),
            json!({"callback_url": "http://auth.internal/", "signing_secret": "abcd"}),
            json!({"callback_url": "http://auth.internal/", "signing_secret": "zz".repeat(32)}),
        ] {
            let (status, error) = admin.call(Method::PUT, &path, Some(body.clone())).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body} -> {error}");
            assert!(error["message"].is_string(), "{error}");
        }
    })
    .await
}
