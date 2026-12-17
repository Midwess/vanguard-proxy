//! The gateway's public signing keys through the real admin listener: `GET /signing-keys`
//! and the startup registration response. Needs a migrated test database.

mod support;

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hyper::{Method, StatusCode};
use sea_orm::EntityTrait;
use serde_json::Value;
use support::{TestResult, rules, unique, with_admin};
use vanguard_config::DatabaseConfig;
use vanguard_postgres::models::signing_keys;

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn lists_the_migrated_public_key_and_never_a_private_one() -> TestResult {
    let db = vanguard_postgres::connect(&DatabaseConfig::from_env()?).await?;
    let stored = signing_keys::Entity::find().all(&db).await?;
    with_admin(async |admin| {
        let (status, headers, body) = admin.request(Method::GET, "/signing-keys", &[], None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(
            headers["content-type"]
                .to_str()
                .unwrap()
                .starts_with("application/json")
        );
        assert!(!body.to_string().contains("private"), "{body}");
        let data = body["data"].as_array().expect("a data array");
        let first = data
            .iter()
            .find(|key| key["generation"] == 1)
            .expect("generation 1");
        let object = first.as_object().unwrap();
        let mut members: Vec<&str> = object.keys().map(String::as_str).collect();
        members.sort_unstable();
        assert_eq!(
            members,
            ["algorithm", "created_at", "generation", "public_key"]
        );
        assert_eq!(first["algorithm"], "ed25519");
        let encoded = first["public_key"].as_str().unwrap();
        assert_eq!(encoded.len(), 43);
        let decoded = URL_SAFE_NO_PAD
            .decode(encoded)
            .expect("base64url without padding");
        assert_eq!(decoded.len(), 32);
        let row = stored.iter().find(|row| row.generation == 1).unwrap();
        assert_eq!(decoded, row.public_key);
        chrono::DateTime::parse_from_rfc3339(first["created_at"].as_str().unwrap())
            .expect("RFC 3339");
        let generations: Vec<i64> = data
            .iter()
            .map(|key| key["generation"].as_i64().unwrap())
            .collect();
        assert!(generations.is_sorted(), "{generations:?}");
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn other_methods_are_not_allowed() -> TestResult {
    with_admin(async |admin| {
        for method in [Method::POST, Method::PUT, Method::DELETE, Method::PATCH] {
            let (status, headers, body) = admin
                .request(method.clone(), "/signing-keys", &[], None)
                .await;
            assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{method}: {body}");
            assert_eq!(headers["allow"], "GET", "{method}");
        }
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn a_registration_carries_the_same_keys() -> TestResult {
    with_admin(async |admin| {
        let service = unique("signed");
        let (status, body) = admin
            .register(&service, "signed-replica", "1.0.0", rules(), &["primary"])
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["status"], "current", "{body}");
        assert!(!body.to_string().contains("private"), "{body}");
        let (status, listed) = admin.call(Method::GET, "/signing-keys", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["signing_keys"], listed["data"]);
        assert!(matches!(&body["signing_keys"], Value::Array(keys) if !keys.is_empty()));
        // A repeated registration answers the same keys.
        let (status, again) = admin
            .register(&service, "signed-replica", "1.0.0", rules(), &["primary"])
            .await;
        assert_eq!(status, StatusCode::OK, "{again}");
        assert_eq!(again["signing_keys"], listed["data"]);
        let (status, _) = admin
            .call(Method::DELETE, &format!("/services/{service}"), None)
            .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
    })
    .await
}
