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

/// A provided middleware declaration served by replica group `group`.
fn provides(name: &str, group: &str) -> Value {
    json!({
        "name": name,
        "path": format!("/_vanguard/middleware/{name}"),
        "forward_headers": ["authorization", "cookie"],
        "replica_groups": [{"name": group}],
    })
}

/// A provider's rules: no routes, only `provided`.
fn provider_rules(provided: &[Value]) -> Value {
    json!({"provided_middleware": provided})
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn invalid_declarations_and_chains_answer_400_and_store_nothing() -> TestResult {
    with_admin(async |admin| {
        let service = unique("identity");
        let name = unique("auth");
        let mut long_path = provides(&name, "default");
        long_path["path"] = json!("/middleware/auth");
        let mut many_headers = provides(&name, "default");
        many_headers["forward_headers"] =
            json!((0..33).map(|i| format!("x-{i}")).collect::<Vec<_>>());
        let nine: Vec<String> = (0..9).map(|i| format!("m{i}")).collect();
        let route = |chain: Value| {
            json!({"routes": [{
                "name": "orders", "path_prefix": "/orders",
                "replica_groups": [{"name": "default"}], "middleware": chain,
            }]})
        };
        let before = admin.revision().await;
        for rules in [
            provider_rules(&[long_path]),
            provider_rules(&[many_headers]),
            json!({"middleware": nine, "routes": []}),
            json!({"middleware": ["auth", "auth"]}),
            route(json!(nine)),
            route(json!(["audit", "audit"])),
        ] {
            let (status, body) = admin
                .register(&service, "web-a:0", "1.0.0", rules.clone(), &["default"])
                .await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{rules}: {body}");
        }
        assert_eq!(admin.revision().await, before);
        let (status, _) = get(admin, &format!("/services/{service}")).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn a_provider_replica_may_serve_only_middleware_groups() -> TestResult {
    with_admin(async |admin| {
        let service = unique("identity");
        let name = unique("auth");
        let (status, body) = admin
            .register(
                &service,
                "identity-a:0",
                "1.0.0",
                provider_rules(&[provides(&name, "auth-replicas")]),
                &["auth-replicas"],
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["status"], "current", "{body}");
        let (_, stored) = get(admin, &format!("/services/{service}/versions/1.0.0")).await;
        assert_eq!(
            stored["rules"]["provided_middleware"][0],
            json!({
                "name": name,
                "path": format!("/_vanguard/middleware/{name}"),
                "timeout_ms": 1000,
                "forward_headers": ["authorization", "cookie"],
                "replica_groups": [{"name": "auth-replicas", "priority": 0}],
            })
        );
        // A group neither a route nor a provided middleware declares is still refused.
        let (status, body) = admin
            .register(
                &service,
                "identity-b:0",
                "1.0.0",
                provider_rules(&[provides(&name, "auth-replicas")]),
                &["other"],
            )
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn reordered_declarations_match_the_stored_rules_and_reordered_chains_do_not() -> TestResult {
    with_admin(async |admin| {
        let service = unique("identity");
        let (auth, audit) = (unique("auth"), unique("audit"));
        let rules = |provided: Vec<Value>, chain: [&str; 2]| {
            json!({
                "middleware": chain,
                "routes": [{"name": "login", "path_prefix": format!("/{service}"),
                    "replica_groups": [{"name": "default"}], "middleware": []}],
                "provided_middleware": provided,
            })
        };
        let first = rules(
            vec![provides(&auth, "default"), provides(&audit, "default")],
            [&auth, &audit],
        );
        let mut reordered_auth = provides(&auth, "default");
        reordered_auth["forward_headers"] = json!(["Cookie", "authorization"]);
        reordered_auth["timeout_ms"] = json!(1000);
        let reordered = rules(
            vec![provides(&audit, "default"), reordered_auth],
            [&auth, &audit],
        );
        let reversed_chain = rules(
            vec![provides(&auth, "default"), provides(&audit, "default")],
            [&audit, &auth],
        );
        let (_, body) = admin
            .register(&service, "a:0", "1.0.0", first, &["default"])
            .await;
        assert_eq!(body["status"], "current", "{body}");
        let (_, body) = admin
            .register(&service, "b:0", "1.0.0", reordered, &["default"])
            .await;
        assert_eq!(body["status"], "current", "{body}");
        let (_, body) = admin
            .register(&service, "c:0", "1.0.0", reversed_chain, &["default"])
            .await;
        assert_eq!(body["status"], "conflict", "{body}");
    })
    .await
}

async fn current_version(admin: &Admin, service: &str) -> Value {
    let (status, body) = get(admin, &format!("/services/{service}")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body["current_version"].clone()
}

/// Registers `replica` of a provider of `names` at `version`, in group `default`, with
/// one route of its own.
async fn provide(
    admin: &Admin,
    service: &str,
    replica: &str,
    version: &str,
    names: &[&str],
) -> Value {
    let provided: Vec<Value> = names.iter().map(|name| provides(name, "default")).collect();
    let rules = json!({
        "routes": [{"name": "api", "path_prefix": format!("/{service}"),
            "replica_groups": [{"name": "default"}]}],
        "provided_middleware": provided,
    });
    let (status, body) = admin
        .register(service, replica, version, rules, &["default"])
        .await;
    assert_eq!(status, StatusCode::OK, "{service} {version}: {body}");
    body
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn a_name_owned_by_another_current_version_rejects_the_whole_version() -> TestResult {
    with_admin(async |admin| {
        let (identity, billing) = (unique("identity"), unique("billing"));
        let auth = unique("auth");
        provide(admin, &identity, "identity-a:0", "2.3.0", &[&auth]).await;
        // `billing` already serves 0.9.0 without the name.
        provide(admin, &billing, "billing-a:0", "0.9.0", &[]).await;

        let body = provide(admin, &billing, "billing-b:0", "1.0.0", &[&auth]).await;
        assert_eq!(body["status"], "conflict", "{body}");
        assert_eq!(body["current_version"], "0.9.0");
        assert_eq!(
            body["reason"],
            format!("version 1.0.0 was rejected: middleware name {auth} is provided by service {identity}")
        );
        assert_eq!(current_version(admin, &billing).await, "0.9.0");
        assert_eq!(current_version(admin, &identity).await, "2.3.0");
        // Rejected versions are not stored, so nothing was recorded for 1.0.0.
        let (status, _) = get(admin, &format!("/services/{billing}/versions/1.0.0")).await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        // A new service whose first version is rejected has no current version.
        let newcomer = unique("newcomer");
        let body = provide(admin, &newcomer, "newcomer-a:0", "1.0.0", &[&auth]).await;
        assert_eq!(body["status"], "conflict", "{body}");
        assert_eq!(body["current_version"], Value::Null);

        // The owner keeps its name across its own new versions.
        let body = provide(admin, &identity, "identity-b:0", "2.4.0", &[&auth]).await;
        assert_eq!(body["status"], "current", "{body}");
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn the_owner_transfers_a_name_by_publishing_a_version_without_it() -> TestResult {
    with_admin(async |admin| {
        let (identity, billing) = (unique("identity"), unique("billing"));
        let auth = unique("auth");
        provide(admin, &identity, "identity-a:0", "2.3.0", &[&auth]).await;
        let body = provide(admin, &billing, "billing-a:0", "1.0.0", &[&auth]).await;
        assert_eq!(body["status"], "conflict", "{body}");

        // The old owner releases the name. The claimant's waiting version is not activated
        // until one of its replicas registers again.
        provide(admin, &identity, "identity-a:0", "2.4.0", &[]).await;
        assert_eq!(current_version(admin, &billing).await, Value::Null);

        let body = provide(admin, &billing, "billing-a:0", "1.0.0", &[&auth]).await;
        assert_eq!(body["status"], "current", "{body}");
        assert_eq!(current_version(admin, &billing).await, "1.0.0");

        // The name is now `billing`'s: the old owner cannot take it back.
        let body = provide(admin, &identity, "identity-a:0", "2.5.0", &[&auth]).await;
        assert_eq!(body["status"], "conflict", "{body}");
        assert_eq!(current_version(admin, &identity).await, "2.4.0");
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn concurrent_claims_of_one_name_leave_exactly_one_owner() -> TestResult {
    with_admin(async |admin| {
        for _ in 0..3 {
            let (first, second) = (unique("first"), unique("second"));
            let auth = unique("auth");
            let names = [auth.as_str()];
            let (a, b) = tokio::join!(
                provide(admin, &first, "first-a:0", "1.0.0", &names),
                provide(admin, &second, "second-a:0", "1.0.0", &names),
            );
            let mut statuses = [a["status"].clone(), b["status"].clone()];
            statuses.sort_by_key(|status| status.to_string());
            assert_eq!(statuses, [json!("conflict"), json!("current")], "{a} {b}");
        }
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn a_name_only_an_outdated_version_declares_is_free() -> TestResult {
    with_admin(async |admin| {
        let (identity, billing) = (unique("identity"), unique("billing"));
        let auth = unique("auth");
        provide(admin, &identity, "identity-a:0", "1.0.0", &[&auth]).await;
        let body = provide(admin, &identity, "identity-b:0", "2.0.0", &[]).await;
        assert_eq!(body["status"], "current", "{body}");
        // `identity-a:0` still runs 1.0.0, which declares the name, but is outdated.
        let (_, replica) = get(admin, &format!("/services/{identity}/replicas/identity-a:0")).await;
        assert_eq!(replica["status"], "outdated");

        let body = provide(admin, &billing, "billing-a:0", "1.0.0", &[&auth]).await;
        assert_eq!(body["status"], "current", "{body}");

        // Moving `identity` back to 1.0.0 would give the name two owners: refused.
        let (status, body) = admin
            .call(
                Method::PUT,
                &format!("/services/{identity}/current-version"),
                Some(json!({"version": "1.0.0"})),
            )
            .await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(
            body["message"],
            format!("version 1.0.0 was rejected: middleware name {auth} is provided by service {billing}")
        );
        assert_eq!(current_version(admin, &identity).await, "2.0.0");
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn the_binding_endpoints_are_gone() -> TestResult {
    with_admin(async |admin| {
        let service = admin.service().await;
        let binding = json!({"callback_url": "http://auth.internal:9000/", "timeout_ms": 500});
        for (method, path, body) in [
            (Method::GET, "middleware", None),
            (Method::PUT, "middleware", Some(binding.clone())),
            (
                Method::PATCH,
                "middleware",
                Some(json!({"timeout_ms": 600})),
            ),
            (Method::DELETE, "middleware", None),
            (Method::POST, "middleware/secret", None),
        ] {
            let (status, body) = admin
                .call(method.clone(), &format!("/services/{service}/{path}"), body)
                .await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{method} {path}: {body}");
            assert_eq!(body, json!({"message": "not found"}));
        }
    })
    .await
}
