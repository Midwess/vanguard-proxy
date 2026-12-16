//! Route and service forwarding settings, registered through startup registration and
//! read through the real admin listener. Needs a migrated test database.

mod support;

use hyper::{Method, StatusCode};
use serde_json::{Value, json};
use support::{Admin, TestResult, unique, with_admin};

/// A service `checkout` route with `fields`, and a group the replicas join.
fn checkout(fields: Value) -> Value {
    let mut route = json!({"name": "checkout", "replica_groups": [{"name": "primary"}]});
    route
        .as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    json!({"routes": [route]})
}

async fn route(admin: &Admin, service: &str) -> Value {
    let (status, route) = admin
        .call(
            Method::GET,
            &format!("/services/{service}/routes/checkout"),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{route}");
    route
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn routes_store_forwarding_settings_with_defaults() -> TestResult {
    with_admin(async |admin| {
        let service = unique("svc");
        let (status, body) = admin
            .register(&service, "web-a:0", "1.0.0", checkout(json!({})), &[])
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let route = route(admin, &service).await;
        assert_eq!(route["strip_path"], false);
        assert_eq!(route["preserve_host"], false);
        // Omitted listeners mean the internal listener only.
        assert_eq!(route["listeners"], json!(["proxy"]));

        let fields =
            json!({"strip_path": true, "preserve_host": true, "listeners": ["proxy_tls", "proxy"]});
        let (status, body) = admin
            .register(&service, "web-a:0", "1.1.0", checkout(fields), &[])
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["status"], "current", "{body}");
        let route = self::route(admin, &service).await;
        assert_eq!(route["strip_path"], true);
        assert_eq!(route["preserve_host"], true);
        assert_eq!(route["listeners"], json!(["proxy", "proxy_tls"]));

        let (status, routes) = admin
            .call(Method::GET, &format!("/services/{service}/routes"), None)
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            routes["data"][0]["listeners"],
            json!(["proxy", "proxy_tls"])
        );

        let before = admin.revision().await;
        for listeners in [
            json!([]),
            json!(["public"]),
            json!(["proxy", "proxy"]),
            json!("proxy"),
        ] {
            let (status, body) = admin
                .register(
                    &service,
                    "web-a:0",
                    "1.2.0",
                    checkout(json!({ "listeners": listeners })),
                    &[],
                )
                .await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{listeners} -> {body}");
        }
        assert_eq!(admin.revision().await, before);
        assert_eq!(self::route(admin, &service).await, route);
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
        assert_eq!(body["current_version"], support::VERSION);

        // Explicit defaults are the same rules as omitted ones.
        let mut explicit = support::rules();
        explicit["retries"] = json!(5);
        for timeout in ["connect_timeout_ms", "write_timeout_ms", "read_timeout_ms"] {
            explicit[timeout] = json!(60000);
        }
        let (status, body) = admin
            .register(&service, "web-a:0", support::VERSION, explicit, &[])
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["status"], "current", "{body}");

        let mut limited = support::rules();
        limited["retries"] = json!(0);
        limited["read_timeout_ms"] = json!(1500);
        let before = admin.revision().await;
        let (status, body) = admin
            .register(&service, "web-b:0", "2.0.0", limited, &[])
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(admin.revision().await, before + 1);
        let (_, body) = admin
            .call(Method::GET, &format!("/services/{service}"), None)
            .await;
        assert_eq!(body["retries"], 0);
        assert_eq!(body["read_timeout_ms"], 1500);
        assert_eq!(body["connect_timeout_ms"], 60000);

        // The limits follow the current version, not the last registration.
        let mut older = support::rules();
        older["retries"] = json!(5);
        let (status, body) = admin
            .register(&service, "web-a:0", support::VERSION, older, &[])
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["status"], "outdated", "{body}");
        let (_, body) = admin
            .call(Method::GET, &format!("/services/{service}"), None)
            .await;
        assert_eq!(body["retries"], 0);

        let before = admin.revision().await;
        for bad in [
            json!({"retries": -1}),
            json!({"retries": 32768}),
            json!({"connect_timeout_ms": 0}),
            json!({"read_timeout_ms": 2147483648_i64}),
            json!({"name": "renamed"}),
        ] {
            let mut rules = support::rules();
            rules
                .as_object_mut()
                .unwrap()
                .extend(bad.as_object().unwrap().clone());
            let (status, body) = admin
                .register(&service, "web-a:0", "3.0.0", rules, &[])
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
        let service = unique("svc");
        let (status, body) = admin
            .register(
                &service,
                "web-a:0",
                "1.0.0",
                checkout(json!({"path_prefix": "/api/orders.v1.Orders/", "strip_prefix": "/api"})),
                &[],
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(route(admin, &service).await["strip_prefix"], "/api");

        for bad in [
            json!({"path_prefix": "/api/orders", "strip_prefix": "/other"}),
            json!({"path_prefix": "/api/orders", "strip_prefix": "api"}),
            json!({"path_prefix": "/api/orders", "strip_prefix": "/"}),
            json!({"path_prefix": "/api/orders", "strip_prefix": "/api", "strip_path": true}),
        ] {
            let (status, body) = admin
                .register(&service, "web-a:0", "1.1.0", checkout(bad.clone()), &[])
                .await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{bad} -> {body}");
        }
    })
    .await
}
