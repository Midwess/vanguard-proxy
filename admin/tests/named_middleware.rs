//! Named middleware through the real admin listener: provided middleware and chains in the
//! versioned rules, name ownership, and the reserved route prefix. Needs a migrated test
//! database.

mod support;

use hyper::{Method, StatusCode};
use serde_json::{Value, json};
use support::{Admin, TestResult, unique, with_admin};

async fn get(admin: &Admin, path: &str) -> (StatusCode, Value) {
    admin.call(Method::GET, path, None).await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn a_route_prefix_under_the_reserved_path_answers_400_and_stores_nothing() -> TestResult {
    with_admin(async |admin| {
        let service = unique("tools");
        let before = admin.revision().await;
        let rules = json!({"routes": [{
            "name": "tools",
            "path_prefix": "/_vanguard/tools",
            "replica_groups": [{"name": "default"}],
        }]});
        let (status, body) = admin
            .register(&service, "web-a:0", "1.0.0", rules, &["default"])
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(
            body["message"],
            "path_prefix must not start with /_vanguard, which Vanguard reserves"
        );
        assert_eq!(admin.revision().await, before);
        let (status, _) = get(admin, &format!("/services/{service}")).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    })
    .await
}
