//! Plugins declared in service rules, read through the real admin listener. Needs a
//! migrated test database.

mod support;

use hyper::{Method, StatusCode};
use serde_json::{Value, json};
use support::{Admin, TestResult, unique, with_admin};

/// Rules with service plugins `service` and, on route `checkout`, route plugins `route`.
/// Route `refunds` is included unless `refunds` is false.
fn rules(service: Value, route: Value, refunds: bool) -> Value {
    let mut routes = vec![json!({"name": "checkout", "plugins": route})];
    if refunds {
        routes.push(json!({"name": "refunds", "plugins": [{"name": "correlation-id"}]}));
    }
    json!({"plugins": service, "routes": routes})
}

async fn plugins(admin: &Admin, path: &str) -> Vec<Value> {
    let (status, list) = admin.call(Method::GET, path, None).await;
    assert_eq!(status, StatusCode::OK, "{list}");
    list["data"].as_array().expect("data").clone()
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn stores_normalized_plugins_per_scope() -> TestResult {
    with_admin(async |admin| {
        let service = unique("svc");
        let before = admin.revision().await;
        let declared = rules(
            json!([{"name": "correlation-id"}]),
            json!([{"name": "correlation-id", "config": {"echo_downstream": true}}]),
            true,
        );
        let (status, body) = admin
            .register(&service, "web-a:0", "1.0.0", declared, &[])
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(admin.revision().await, before + 1);

        let listed = plugins(admin, &format!("/services/{service}/plugins")).await;
        assert_eq!(listed.len(), 1, "{listed:?}");
        let created = &listed[0];
        assert_eq!(created["name"], "correlation-id");
        assert_eq!(created["enabled"], true);
        assert_eq!(created["route"], Value::Null);
        assert_eq!(
            created["config"],
            json!({"header_name": "Kong-Request-ID", "generator": "uuid#counter", "echo_downstream": false})
        );
        let (status, read) = admin
            .call(
                Method::GET,
                &format!("/plugins/{}", created["id"].as_str().expect("id")),
                None,
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(&read, created);

        let listed = plugins(admin, &format!("/services/{service}/routes/checkout/plugins")).await;
        assert_eq!(listed.len(), 1, "{listed:?}");
        assert!(listed[0]["route"]["id"].is_string());
        assert_eq!(listed[0]["config"]["echo_downstream"], true);
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn invalid_plugins_leave_the_revision_unchanged() -> TestResult {
    with_admin(async |admin| {
        let service = admin.service().await;
        let before = admin.revision().await;
        for plugins in [
            json!([{"name": "correlation-id"}, {"name": "correlation-id"}]),
            json!([{"name": "grpc-web"}]),
            json!([{"name": "request-size-limiting", "config": {"allowed_payload_size": -1}}]),
            json!([{"name": "request-size-limiting", "priority": 1}]),
        ] {
            let (status, response) = admin
                .register(
                    &service,
                    "web-a:0",
                    "2.0.0",
                    rules(plugins.clone(), json!([]), true),
                    &[],
                )
                .await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{plugins} -> {response}");
            assert!(response["message"].is_string(), "{response}");
        }
        assert_eq!(admin.revision().await, before);
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn plugins_change_only_with_a_new_version_and_keep_their_ids() -> TestResult {
    with_admin(async |admin| {
        let service = unique("svc");
        let limit = |config: Value, enabled| json!([{"name": "request-size-limiting", "config": config, "enabled": enabled}]);
        let (status, _) = admin
            .register(&service, "web-a:0", "1.0.0", rules(limit(json!({"allowed_payload_size": 5}), true), json!([]), true), &[])
            .await;
        assert_eq!(status, StatusCode::OK);
        let created = plugins(admin, &format!("/services/{service}/plugins")).await[0].clone();
        let path = format!("/plugins/{}", created["id"].as_str().expect("id"));

        // The plugin endpoints no longer write.
        let before = admin.revision().await;
        for method in [Method::PATCH, Method::DELETE] {
            let (status, _) = admin
                .call(method.clone(), &path, Some(json!({"enabled": false})))
                .await;
            assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{method}");
        }
        assert_eq!(admin.revision().await, before);

        let (status, body) = admin
            .register(
                &service,
                "web-a:0",
                "1.1.0",
                rules(limit(json!({"allowed_payload_size": 5, "size_unit": "kilobytes"}), false), json!([]), true),
                &[],
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let (status, changed) = admin.call(Method::GET, &path, None).await;
        assert_eq!(status, StatusCode::OK, "{changed}");
        assert_eq!(
            changed["config"],
            json!({"allowed_payload_size": 5, "size_unit": "kilobytes", "require_content_length": false})
        );
        assert_eq!(changed["enabled"], false);

        let (status, _) = admin
            .register(&service, "web-a:0", "1.2.0", rules(json!([]), json!([]), true), &[])
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(admin.call(Method::GET, &path, None).await.0, StatusCode::NOT_FOUND);
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn route_plugins_follow_their_route() -> TestResult {
    with_admin(async |admin| {
        let service = unique("svc");
        let (status, _) = admin
            .register(
                &service,
                "web-a:0",
                "1.0.0",
                rules(json!([]), json!([]), true),
                &[],
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        let plugin = plugins(
            admin,
            &format!("/services/{service}/routes/refunds/plugins"),
        )
        .await[0]
            .clone();
        let path = format!("/plugins/{}", plugin["id"].as_str().expect("id"));

        // A version that keeps the route keeps its ID, so the plugin stays.
        let mut kept = rules(json!([]), json!([]), true);
        kept["retries"] = json!(2);
        let (status, _) = admin
            .register(&service, "web-a:0", "1.1.0", kept, &[])
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            admin.call(Method::GET, &path, None).await,
            (StatusCode::OK, plugin)
        );

        // A version without the route drops its plugins.
        let (status, _) = admin
            .register(
                &service,
                "web-a:0",
                "1.2.0",
                rules(json!([]), json!([]), false),
                &[],
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            admin.call(Method::GET, &path, None).await.0,
            StatusCode::NOT_FOUND
        );
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn disabled_plugins_stay_out_of_the_routing_snapshot() -> TestResult {
    use vanguard_postgres::routing::{Reader, SnapshotRows};

    let config = vanguard_config::DatabaseConfig::from_env()?;
    with_admin(async |admin| {
        let service = unique("svc");
        let disabled = json!([{"name": "correlation-id", "enabled": false}]);
        let (status, body) = admin
            .register(
                &service,
                "web-a:0",
                "1.0.0",
                rules(disabled, json!([]), false),
                &[],
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let id = plugins(admin, &format!("/services/{service}/plugins")).await[0]["id"]
            .as_str()
            .expect("id")
            .to_owned();
        let reader = Reader::connect(&config).await.expect("reader");
        let loaded = |rows: Option<SnapshotRows>| {
            rows.expect("snapshot")
                .plugins
                .iter()
                .any(|plugin| plugin.id == id)
        };
        assert!(!loaded(reader.load(None).await.expect("load")));

        let enabled = json!([{"name": "correlation-id"}]);
        let (status, _) = admin
            .register(
                &service,
                "web-a:0",
                "1.1.0",
                rules(enabled, json!([]), false),
                &[],
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert!(loaded(reader.load(None).await.expect("load")));
    })
    .await
}
