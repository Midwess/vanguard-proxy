//! Service versions through the real admin listener: startup registration, statuses, the
//! current version, operator moves, version reads, and the removed rule writes. Needs a
//! migrated test database.

mod support;

use hyper::{Method, StatusCode, header};
use sea_orm::{ColumnTrait, EntityTrait, PaginatorTrait, QueryFilter, Set};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use support::{Admin, TestResult, unique, with_admin, with_admin_settings};
use vanguard_postgres::{
    models::{
        caller_groups, replica_group_memberships, replica_groups, replicas, routes,
        service_versions, services,
    },
    new_id,
    service_rules::{ReplicaGroupRule, RouteRule, ServiceRules},
};

/// A route forwarding `prefix` to replica group `default`, with `fields`.
fn route(name: &str, prefix: &str, fields: Value) -> Value {
    let mut route = json!({
        "name": name,
        "path_prefix": prefix,
        "replica_groups": [{"name": "default"}],
    });
    route
        .as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    route
}

/// `orders` v1: one route.
fn v1() -> Value {
    json!({"routes": [route("orders", "/orders", json!({}))]})
}

/// `orders` v2: an extra admin route restricted to office networks, and a rate limit on
/// `orders`.
fn v2() -> Value {
    json!({"routes": [
        route("orders", "/orders", json!({
            "plugins": [{"name": "rate-limiting", "config": {"minute": 100}}],
        })),
        route("orders-admin", "/orders/admin", json!({
            "priority": 10,
            "plugins": [{"name": "ip-restriction", "config": {"allow": ["10.0.0.0/8"]}}],
        })),
    ]})
}

async fn register(
    admin: &Admin,
    service: &str,
    replica: &str,
    version: &str,
    rules: Value,
) -> Value {
    let (status, body) = admin
        .register(service, replica, version, rules, &["default"])
        .await;
    assert_eq!(status, StatusCode::OK, "{replica} {version}: {body}");
    // Every registration answers the gateway's metadata and its public keys. Compare the
    // status fields independently of the serving process's identity.
    let mut body = body;
    let fields = body.as_object_mut().expect("registration object");
    fields.remove("gateway");
    fields.remove("readiness");
    let keys = fields.remove("signing_keys");
    assert!(
        matches!(&keys, Some(Value::Array(keys)) if !keys.is_empty()),
        "{replica} {version}: {keys:?}"
    );
    body
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn development_replaces_current_rules_without_bumping_the_service_version() -> TestResult {
    with_admin_settings(true, async |admin| {
        let service = unique("development-orders");
        register(admin, &service, "web-a:0", "1.0.0", v1()).await;
        register(admin, &service, "web-b:0", "1.0.0", v1()).await;
        let before = admin.revision().await;
        let replacement = json!({"routes": [route("billing", "/billing", json!({}))]});
        let body = register(admin, &service, "web-a:0", "1.0.0", replacement.clone()).await;
        assert_eq!(body["status"], "current");
        assert_eq!(current_version(admin, &service).await, "1.0.0");
        assert_eq!(route_names(admin, &service).await, ["billing"]);
        assert_eq!(status_of(admin, &service, "web-b:0").await, "conflict");
        assert_eq!(admin.revision().await, before + 1);

        let body = register(admin, &service, "web-b:0", "1.0.0", replacement).await;
        assert_eq!(body["status"], "current");
        let before_invalid = admin.revision().await;
        let missing_group = vanguard_postgres::new_id();
        let invalid = json!({"routes": [route("orders", "/orders", json!({
            "caller_group_id": missing_group
        }))]});
        let (status, body) = admin
            .register(&service, "web-a:0", "1.0.0", invalid, &["default"])
            .await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(route_names(admin, &service).await, ["billing"]);
        assert_eq!(admin.revision().await, before_invalid);
    })
    .await
}

async fn get(admin: &Admin, path: &str) -> Value {
    let (status, body) = admin.call(Method::GET, path, None).await;
    assert_eq!(status, StatusCode::OK, "{path}: {body}");
    body
}

async fn status_of(admin: &Admin, service: &str, replica: &str) -> String {
    get(admin, &format!("/services/{service}/replicas/{replica}")).await["status"]
        .as_str()
        .expect("status")
        .to_owned()
}

async fn current_version(admin: &Admin, service: &str) -> Value {
    get(admin, &format!("/services/{service}")).await["current_version"].clone()
}

/// Route names with the IDs of each route, its replica groups and its plugins.
async fn ids(admin: &Admin, service: &str) -> BTreeMap<String, (String, Vec<String>, Vec<String>)> {
    let mut ids = BTreeMap::new();
    for route in get(admin, &format!("/services/{service}")).await["routes"]
        .as_array()
        .expect("routes")
    {
        let name = route["name"].as_str().unwrap().to_owned();
        let groups = route["replica_groups"]
            .as_array()
            .unwrap()
            .iter()
            .map(|group| group["id"].as_str().unwrap().to_owned())
            .collect();
        let plugins =
            get(admin, &format!("/services/{service}/routes/{name}/plugins")).await["data"]
                .as_array()
                .unwrap()
                .iter()
                .map(|plugin| plugin["id"].as_str().unwrap().to_owned())
                .collect();
        ids.insert(
            name,
            (route["id"].as_str().unwrap().to_owned(), groups, plugins),
        );
    }
    ids
}

async fn route_names(admin: &Admin, service: &str) -> Vec<String> {
    ids(admin, service).await.into_keys().collect()
}

async fn move_to(admin: &Admin, service: &str, version: &str) -> (StatusCode, Value) {
    admin
        .call(
            Method::PUT,
            &format!("/services/{service}/current-version"),
            Some(json!({"version": version})),
        )
        .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn the_first_registration_creates_the_service_at_its_version() -> TestResult {
    with_admin(async |admin| {
        let service = unique("orders");
        let before = admin.revision().await;
        let body = register(admin, &service, "web-a:0", "1.0.0", v1()).await;
        assert_eq!(
            body,
            json!({"status": "current", "version": "1.0.0", "current_version": "1.0.0"})
        );
        assert_eq!(admin.revision().await, before + 1);
        assert_eq!(current_version(admin, &service).await, "1.0.0");
        assert_eq!(route_names(admin, &service).await, ["orders"]);

        let replica = get(admin, &format!("/services/{service}/replicas/web-a:0")).await;
        assert_eq!(replica["version"], "1.0.0");
        assert_eq!(replica["status"], "current");
        assert_eq!(replica["groups"], json!(["default"]));
        let stored = get(admin, &format!("/services/{service}/versions/1.0.0")).await;
        assert_eq!(replica["rules_hash"], stored["rules_hash"]);

        // The same version and rules from another replica, and again from the first.
        let body = register(admin, &service, "web-b:0", "1.0.0", v1()).await;
        assert_eq!(body["status"], "current");
        assert!(body.get("reason").is_none(), "{body}");
        let first = ids(admin, &service).await;
        let body = register(admin, &service, "web-a:0", "1.0.0", v1()).await;
        assert_eq!(body["status"], "current");
        assert_eq!(ids(admin, &service).await, first);
        // Every registration is one revision, whatever its outcome.
        assert_eq!(admin.revision().await, before + 3);
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn rules_are_immutable_per_version() -> TestResult {
    with_admin(async |admin| {
        let service = unique("orders");
        register(admin, &service, "web-a:0", "1.0.0", v1()).await;
        let stored = get(admin, &format!("/services/{service}/versions/1.0.0")).await;

        // Same rules in another order and header-name case hash the same.
        let headers = |name: &str| json!({"headers": {name: ["acme"]}});
        let ordered = json!({"routes": [
            route("a", "/a", headers("X-Tenant")),
            route("b", "/b", json!({})),
        ]});
        let reordered = json!({"routes": [
            route("b", "/b", json!({"listeners": ["proxy"]})),
            route("a", "/a", headers("x-tenant")),
        ]});
        let other = unique("orders");
        assert_eq!(register(admin, &other, "web-a:0", "1.0.0", ordered).await["status"], "current");
        assert_eq!(register(admin, &other, "web-b:0", "1.0.0", reordered).await["status"], "current");

        let before = admin.revision().await;
        let body = register(admin, &service, "web-b:0", "1.0.0", v2()).await;
        assert_eq!(body["status"], "conflict", "{body}");
        assert_eq!(body["current_version"], "1.0.0");
        assert_eq!(
            body["reason"],
            "the rules differ from the rules stored for version 1.0.0; raise the version when the rules change"
        );
        assert_eq!(admin.revision().await, before + 1);
        assert_eq!(get(admin, &format!("/services/{service}/versions/1.0.0")).await, stored);
        assert_eq!(route_names(admin, &service).await, ["orders"]);
        assert_eq!(status_of(admin, &service, "web-a:0").await, "current");
        let conflicting = get(admin, &format!("/services/{service}/replicas/web-b:0")).await;
        assert_ne!(conflicting["rules_hash"], stored["rules_hash"]);
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn a_higher_version_advances_and_an_old_replica_cannot_return() -> TestResult {
    with_admin(async |admin| {
        let service = unique("orders");
        register(admin, &service, "web-a:0", "1.4.0", v1()).await;
        let v1_ids = ids(admin, &service).await;

        let body = register(admin, &service, "web-b:0", "1.5.0", v2()).await;
        assert_eq!(
            body,
            json!({"status": "current", "version": "1.5.0", "current_version": "1.5.0"})
        );
        assert_eq!(status_of(admin, &service, "web-a:0").await, "outdated");
        // Stable IDs: the kept route and group keep theirs.
        let v2_ids = ids(admin, &service).await;
        assert_eq!(v2_ids["orders"].0, v1_ids["orders"].0);
        assert_eq!(v2_ids["orders"].1, v1_ids["orders"].1);
        let plugins = get(
            admin,
            &format!("/services/{service}/routes/orders-admin/plugins"),
        )
        .await;
        assert_eq!(plugins["data"][0]["name"], "ip-restriction");

        // The old replica restarts: outdated, and the rules stay.
        let before = admin.revision().await;
        let body = register(admin, &service, "web-a:0", "1.4.0", v1()).await;
        assert_eq!(body["status"], "outdated");
        assert_eq!(body["current_version"], "1.5.0");
        assert_eq!(
            body["reason"],
            "version 1.5.0 is current; this replica receives no new requests"
        );
        assert_eq!(admin.revision().await, before + 1);
        assert_eq!(ids(admin, &service).await, v2_ids);
        assert_eq!(current_version(admin, &service).await, "1.5.0");

        // A lower version never seen before is stored, unchecked, as outdated.
        let body = register(admin, &service, "web-c:0", "1.4.5", v1()).await;
        assert_eq!(body["status"], "outdated");
        assert_eq!(
            get(admin, &format!("/services/{service}/versions/1.4.5")).await["current"],
            false
        );

        // A conflict on a lower version.
        let body = register(admin, &service, "web-c:0", "1.4.0", v2()).await;
        assert_eq!(body["status"], "conflict");

        // Removing every replica of the current version does not lower it.
        let (status, _) = admin
            .call(
                Method::DELETE,
                &format!("/services/{service}/replicas/web-b:0"),
                None,
            )
            .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert_eq!(current_version(admin, &service).await, "1.5.0");
        assert_eq!(status_of(admin, &service, "web-a:0").await, "outdated");
        assert_eq!(ids(admin, &service).await, v2_ids);

        // A later version that omits a route removes it with its groups and plugins.
        let body = register(admin, &service, "web-d:0", "1.6.0", v1()).await;
        assert_eq!(body["status"], "current");
        let v3_ids = ids(admin, &service).await;
        assert_eq!(route_names(admin, &service).await, ["orders"]);
        assert_eq!(v3_ids["orders"].0, v1_ids["orders"].0);
        assert!(v3_ids["orders"].2.is_empty());
        let (status, _) = admin
            .call(
                Method::GET,
                &format!("/plugins/{}", v2_ids["orders-admin"].2[0]),
                None,
            )
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn kept_plugins_keep_their_ids_across_versions() -> TestResult {
    with_admin(async |admin| {
        let service = unique("orders");
        register(admin, &service, "web-a:0", "1.4.0", v2()).await;
        let before = ids(admin, &service).await;
        let mut changed = v2();
        changed["routes"][0]["plugins"][0]["config"]["minute"] = json!(50);
        changed["retries"] = json!(1);
        register(admin, &service, "web-a:0", "1.5.0", changed).await;
        let after = ids(admin, &service).await;
        assert_eq!(after, before);
        let plugin = get(admin, &format!("/plugins/{}", after["orders"].2[0])).await;
        assert_eq!(plugin["config"]["minute"], 50);
        assert_eq!(
            get(admin, &format!("/services/{service}")).await["retries"],
            1
        );
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn versions_follow_semver_precedence() -> TestResult {
    with_admin(async |admin| {
        let service = unique("orders");
        let body = register(admin, &service, "web-a:0", "1.4.0+a1b2", v1()).await;
        assert_eq!(body["version"], "1.4.0");
        let body = register(admin, &service, "web-b:0", "1.4.0+c3d4", v1()).await;
        assert_eq!(body["status"], "current");
        assert_eq!(body["version"], "1.4.0");

        let body = register(admin, &service, "web-c:0", "1.4.0-rc.1", v2()).await;
        assert_eq!(body["status"], "outdated");
        assert_eq!(current_version(admin, &service).await, "1.4.0");

        register(admin, &service, "web-d:0", "1.9.0", v1()).await;
        let body = register(admin, &service, "web-e:0", "1.10.0", v1()).await;
        assert_eq!(body["status"], "current");
        assert_eq!(current_version(admin, &service).await, "1.10.0");

        // One replica ID serves two services, each with its own versions.
        let auth = unique("auth");
        register(admin, &auth, "web-a:0", "2.0.0", v1()).await;
        assert_eq!(current_version(admin, &auth).await, "2.0.0");
        assert_eq!(current_version(admin, &service).await, "1.10.0");
        let instance = get(admin, "/replicas/web-a:0").await;
        let versions: BTreeSet<_> = instance["registrations"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|registration| {
                registration["service"] == auth.as_str()
                    || registration["service"] == service.as_str()
            })
            .map(|registration| {
                (
                    registration["service"].as_str().unwrap().to_owned(),
                    registration["version"].as_str().unwrap().to_owned(),
                    registration["status"].as_str().unwrap().to_owned(),
                )
            })
            .collect();
        assert_eq!(
            versions,
            BTreeSet::from([
                (auth.clone(), "2.0.0".to_owned(), "current".to_owned()),
                (service.clone(), "1.4.0".to_owned(), "outdated".to_owned()),
            ])
        );
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn invalid_registrations_store_nothing() -> TestResult {
    with_admin(async |admin| {
        let service = unique("orders");
        let before = admin.revision().await;
        let replica = json!({"detect_ip": false, "url": "http://replica.internal:8080/", "groups": ["default"]});
        for (body, message) in [
            (
                json!({"version": "1.4", "rules": v1(), "replica": replica}),
                Some("version must be a SemVer 2.0.0 version"),
            ),
            (
                json!({"version": format!("1.0.0-{}", "a".repeat(123)), "rules": v1(), "replica": replica}),
                Some("version must be at most 128 bytes"),
            ),
            (
                json!({"version": "1.0.0", "rules": {"routes": [route("orders", "/orders", json!({"listeners": []}))]}, "replica": replica}),
                Some("listeners must not be empty; omit it for the internal listener"),
            ),
            (
                json!({"version": "1.0.0", "rules": {"routes": [route("a", "/a", json!({})), route("a", "/b", json!({}))]}, "replica": replica}),
                Some("duplicate route name"),
            ),
            (
                json!({"version": "1.0.0", "rules": {"plugins": [{"name": "grpc-web"}]}, "replica": replica}),
                None,
            ),
            (
                json!({"version": "1.0.0", "rules": v1(), "replica": {"detect_ip": false, "url": "http://replica.internal:8080/", "groups": ["undeclared"]}}),
                Some("replica group undeclared is not declared by any route or provided middleware"),
            ),
            (
                json!({"version": "1.0.0", "rules": v1(), "replica": {"detect_ip": true, "groups": []}}),
                Some("port is required for an IP-detected replica"),
            ),
            (
                json!({"version": "1.0.0", "rules": v1(), "replica": {"port": 8080, "group_ids": []}}),
                None,
            ),
            (json!({"version": "1.0.0", "rules": v1()}), None),
        ] {
            let (status, response) = admin
                .call(
                    Method::PUT,
                    &format!("/services/{service}/replicas/web-a:0"),
                    Some(body.clone()),
                )
                .await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body} -> {response}");
            if let Some(message) = message {
                assert_eq!(response["message"], message, "{body}");
            }
        }
        // A ULID is not a service name.
        let (status, _) = admin
            .register(&ulid::Ulid::generate().to_string(), "web-a:0", "1.0.0", v1(), &[])
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(admin.revision().await, before);
        let (status, _) = admin.call(Method::GET, &format!("/services/{service}"), None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn routes_without_listeners_are_internal() -> TestResult {
    with_admin(async |admin| {
        let service = unique("orders");
        let omitted = json!({"routes": [route("orders", "/orders", json!({}))]});
        let internal =
            json!({"routes": [route("orders", "/orders", json!({"listeners": ["proxy"]}))]});
        register(admin, &service, "web-a:0", "1.0.0", omitted).await;
        let body = register(admin, &service, "web-b:0", "1.0.0", internal).await;
        assert_eq!(body["status"], "current");
        let route = get(admin, &format!("/services/{service}/routes/orders")).await;
        assert_eq!(route["listeners"], json!(["proxy"]));
        let stored = get(admin, &format!("/services/{service}/versions/1.0.0")).await;
        assert_eq!(stored["rules"]["routes"][0]["listeners"], json!(["proxy"]));
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn replicas_join_every_group_with_their_names() -> TestResult {
    with_admin(async |admin| {
        let service = unique("orders");
        let rules = json!({"routes": [
            route("a", "/a", json!({})),
            route("b", "/b", json!({})),
            {"name": "c", "path_prefix": "/c", "replica_groups": [{"name": "canary"}]},
        ]});
        register(admin, &service, "web-a:0", "1.0.0", rules).await;
        let service_id = get(admin, &format!("/services/{service}")).await["id"]
            .as_str()
            .unwrap()
            .to_owned();
        let db = vanguard_postgres::connect(&vanguard_config::DatabaseConfig::from_env().unwrap())
            .await
            .unwrap();
        let memberships = replica_group_memberships::Entity::find()
            .filter(replica_group_memberships::Column::ServiceId.eq(&service_id))
            .filter(replica_group_memberships::Column::ReplicaId.eq("web-a:0"))
            .count(&db)
            .await
            .unwrap();
        assert_eq!(memberships, 2);

        // A replica PATCH takes group names and refuses the version.
        let path = format!("/services/{service}/replicas/web-a:0");
        let (status, patched) = admin
            .call(
                Method::PATCH,
                &path,
                Some(json!({"groups": ["canary"], "weight": 2})),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{patched}");
        assert_eq!(patched["groups"], json!(["canary"]));
        assert_eq!(patched["version"], "1.0.0");
        assert_eq!(patched["status"], "current");
        let memberships = replica_group_memberships::Entity::find()
            .filter(replica_group_memberships::Column::ServiceId.eq(&service_id))
            .filter(replica_group_memberships::Column::ReplicaId.eq("web-a:0"))
            .count(&db)
            .await
            .unwrap();
        assert_eq!(memberships, 1);
        let before = admin.revision().await;
        let (status, refused) = admin
            .call(Method::PATCH, &path, Some(json!({"version": "2.0.0"})))
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{refused}");
        assert_eq!(admin.revision().await, before);
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn a_missing_caller_group_rejects_the_whole_version() -> TestResult {
    with_admin(async |admin| {
        let service = unique("orders");
        register(admin, &service, "web-a:0", "1.4.0", v1()).await;
        let caller_group = ulid::Ulid::generate().to_string();
        let office = json!({"routes": [route("orders", "/orders", json!({"caller_group_id": caller_group}))]});

        let before = admin.revision().await;
        let body = register(admin, &service, "web-b:0", "1.5.0", office.clone()).await;
        assert_eq!(body["status"], "conflict", "{body}");
        assert_eq!(body["current_version"], "1.4.0");
        assert_eq!(
            body["reason"],
            format!("version 1.5.0 was rejected: caller group {caller_group} does not exist")
        );
        assert_eq!(admin.revision().await, before + 1);
        let (status, _) = admin
            .call(Method::GET, &format!("/services/{service}/versions/1.5.0"), None)
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(status_of(admin, &service, "web-a:0").await, "current");

        // Once the caller group exists, the next registration of the version is accepted,
        // and the earlier replica with the same rules becomes current too.
        let db = vanguard_postgres::connect(&vanguard_config::DatabaseConfig::from_env().unwrap())
            .await
            .unwrap();
        caller_groups::Entity::insert(caller_groups::ActiveModel {
            id: Set(caller_group.clone()),
            name: Set(unique("office")),
        })
        .exec(&db)
        .await
        .unwrap();
        let body = register(admin, &service, "web-c:0", "1.5.0", office).await;
        assert_eq!(body["status"], "current", "{body}");
        assert_eq!(status_of(admin, &service, "web-b:0").await, "current");
        assert_eq!(status_of(admin, &service, "web-a:0").await, "outdated");

        // A new service whose first version is rejected has no current version.
        let fresh = unique("orders");
        let missing = ulid::Ulid::generate().to_string();
        let rejected = json!({"routes": [route("orders", "/orders", json!({"caller_group_id": missing}))]});
        let body = register(admin, &fresh, "web-a:0", "1.0.0", rejected).await;
        assert_eq!(body["status"], "conflict");
        assert_eq!(body["current_version"], Value::Null);
        assert_eq!(current_version(admin, &fresh).await, Value::Null);
        assert!(route_names(admin, &fresh).await.is_empty());
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn concurrent_first_registrations_share_one_service() -> TestResult {
    with_admin(async |admin| {
        let service = unique("orders");
        let before = admin.revision().await;
        let (a, b) = tokio::join!(
            admin.register(&service, "web-a:0", "1.0.0", v1(), &["default"]),
            admin.register(&service, "web-b:0", "1.0.0", v1(), &["default"]),
        );
        assert_eq!(a.0, StatusCode::OK, "{}", a.1);
        assert_eq!(b.0, StatusCode::OK, "{}", b.1);
        assert_eq!(a.1["status"], "current");
        assert_eq!(b.1["status"], "current");
        assert_eq!(admin.revision().await, before + 2);
        let ids: BTreeSet<_> = ["web-a:0", "web-b:0"]
            .into_iter()
            .map(|replica| replica.to_owned())
            .collect();
        let (_, replicas) = admin
            .call(Method::GET, &format!("/services/{service}/replicas"), None)
            .await;
        let listed: BTreeSet<_> = replicas["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|replica| replica["id"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(listed, ids);
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn operators_move_the_current_version() -> TestResult {
    with_admin(async |admin| {
        let service = unique("orders");
        register(admin, &service, "web-a:0", "1.4.0", v1()).await;
        register(admin, &service, "web-b:0", "1.5.0", v2()).await;

        let before = admin.revision().await;
        let (status, moved) = move_to(admin, &service, "1.4.0").await;
        assert_eq!(status, StatusCode::OK, "{moved}");
        assert_eq!(moved["current_version"], "1.4.0");
        assert_eq!(moved["name"], service.as_str());
        assert_eq!(admin.revision().await, before + 1);
        assert_eq!(route_names(admin, &service).await, ["orders"]);
        assert_eq!(status_of(admin, &service, "web-a:0").await, "current");
        assert_eq!(status_of(admin, &service, "web-b:0").await, "conflict");
        let withdrawn = get(admin, &format!("/services/{service}/versions/1.5.0")).await;
        assert_eq!(withdrawn["withdrawn"], true);

        // The withdrawn version registering again stays a conflict.
        let body = register(admin, &service, "web-c:0", "1.5.0", v2()).await;
        assert_eq!(body["status"], "conflict");
        assert_eq!(body["current_version"], "1.4.0");
        assert_eq!(
            body["reason"],
            "version 1.5.0 was withdrawn by an operator; raise the version to register new rules"
        );

        // Moving forward to it re-enables it.
        let (status, moved) = move_to(admin, &service, "1.5.0").await;
        assert_eq!(status, StatusCode::OK, "{moved}");
        assert_eq!(
            get(admin, &format!("/services/{service}/versions/1.5.0")).await["withdrawn"],
            false
        );
        assert_eq!(status_of(admin, &service, "web-b:0").await, "current");
        assert_eq!(status_of(admin, &service, "web-c:0").await, "current");
        assert_eq!(status_of(admin, &service, "web-a:0").await, "outdated");
        assert_eq!(
            route_names(admin, &service).await,
            ["orders", "orders-admin"]
        );

        // Back again, then a version never stored before still advances.
        assert_eq!(move_to(admin, &service, "1.4.0").await.0, StatusCode::OK);
        let body = register(admin, &service, "web-d:0", "1.5.1", v2()).await;
        assert_eq!(body["status"], "current");
        assert_eq!(current_version(admin, &service).await, "1.5.1");
        assert_eq!(status_of(admin, &service, "web-b:0").await, "conflict");

        // Refusals change nothing.
        let before = admin.revision().await;
        let (status, body) = move_to(admin, &service, "9.9.9").await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert_eq!(body["message"], "service version not found");
        let (status, _) = move_to(admin, &unique("missing"), "1.4.0").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _) = move_to(admin, &service, "latest").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let (status, _) = admin
            .call(
                Method::PUT,
                &format!("/services/{service}/current-version"),
                Some(json!({"version": "1.4.0", "withdraw": false})),
            )
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(admin.revision().await, before);
        assert_eq!(current_version(admin, &service).await, "1.5.1");
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn moving_to_a_version_that_fails_the_global_check_is_a_conflict() -> TestResult {
    with_admin(async |admin| {
        let service = unique("orders");
        let group_name = unique("office");
        let (status, group) = admin
            .call(
                Method::POST,
                "/caller-groups",
                Some(json!({"name": group_name, "networks": ["10.0.0.0/8"]})),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "{group}");
        let office = json!({"routes": [route("orders", "/orders", json!({"caller_group_id": group["id"]}))]});
        register(admin, &service, "web-a:0", "1.0.0", office).await;
        register(admin, &service, "web-b:0", "2.0.0", v1()).await;
        // No current rule references the group any more, so it can be deleted.
        let (status, _) = admin
            .call(Method::DELETE, &format!("/caller-groups/{group_name}"), None)
            .await;
        assert_eq!(status, StatusCode::NO_CONTENT);

        let before = admin.revision().await;
        let (status, body) = move_to(admin, &service, "1.0.0").await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(
            body["message"],
            format!(
                "version 1.0.0 was rejected: caller group {} does not exist",
                group["id"].as_str().unwrap()
            )
        );
        assert_eq!(admin.revision().await, before);
        assert_eq!(current_version(admin, &service).await, "2.0.0");
        assert_eq!(get(admin, &format!("/services/{service}/versions/2.0.0")).await["withdrawn"], false);
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn operators_read_stored_versions() -> TestResult {
    with_admin(async |admin| {
        let service = unique("orders");
        for (replica, version, rules) in [
            ("web-a:0", "1.0.0", v1()),
            ("web-b:0", "1.1.0", v2()),
            ("web-c:0", "1.0.1", v1()),
        ] {
            register(admin, &service, replica, version, rules).await;
        }

        let mut seen = Vec::new();
        let mut next = Some(format!("/services/{service}/versions?size=1"));
        while let Some(path) = next.take() {
            let page = get(admin, &path).await;
            for row in page["data"].as_array().unwrap() {
                assert!(row.get("rules").is_none(), "{row}");
                assert_eq!(row["withdrawn"], false);
                seen.push((
                    row["version"].as_str().unwrap().to_owned(),
                    row["current"].as_bool().unwrap(),
                ));
            }
            next = page["next"].as_str().map(str::to_owned);
            assert!(seen.len() <= 3, "{seen:?}");
        }
        assert_eq!(
            seen,
            [
                ("1.0.0".to_owned(), false),
                ("1.0.1".to_owned(), false),
                ("1.1.0".to_owned(), true),
            ]
        );

        let read = get(admin, &format!("/services/{service}/versions/1.1.0")).await;
        assert_eq!(read["version"], "1.1.0");
        assert_eq!(read["current"], true);
        assert_eq!(read["withdrawn"], false);
        assert_eq!(read["rules"]["routes"][1]["name"], "orders-admin");
        assert_eq!(read["rules"]["routes"][1]["listeners"], json!(["proxy"]));
        assert_eq!(read["rules_hash"].as_str().map(str::len), Some(64));
        for (path, expected) in [
            (
                format!("/services/{service}/versions/2.0.0"),
                StatusCode::NOT_FOUND,
            ),
            (
                format!("/services/{service}/versions/latest"),
                StatusCode::BAD_REQUEST,
            ),
            (
                format!("/services/{}/versions", unique("missing")),
                StatusCode::NOT_FOUND,
            ),
        ] {
            assert_eq!(
                admin.call(Method::GET, &path, None).await.0,
                expected,
                "{path}"
            );
        }
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn rule_writes_answer_405_and_reads_remain() -> TestResult {
    with_admin(async |admin| {
        let service = unique("orders");
        register(admin, &service, "web-a:0", "1.0.0", v2()).await;
        let plugin = get(admin, &format!("/services/{service}/routes/orders/plugins")).await["data"][0]
            ["id"]
            .as_str()
            .unwrap()
            .to_owned();
        let routes = format!("/services/{service}/routes");
        let route = format!("{routes}/orders");
        let groups = format!("{route}/replica-groups");
        let group = format!("{groups}/default");
        let removed = [
            (Method::POST, "/services".to_owned()),
            (Method::PUT, format!("/services/{service}")),
            (Method::PATCH, format!("/services/{service}")),
            (Method::POST, routes.clone()),
            (Method::PUT, route.clone()),
            (Method::PATCH, route.clone()),
            (Method::DELETE, route.clone()),
            (Method::POST, groups.clone()),
            (Method::PUT, group.clone()),
            (Method::PATCH, group.clone()),
            (Method::DELETE, group.clone()),
            (Method::POST, format!("/services/{service}/plugins")),
            (Method::POST, format!("{route}/plugins")),
            (Method::PATCH, format!("/plugins/{plugin}")),
            (Method::DELETE, format!("/plugins/{plugin}")),
        ];
        let before = admin.revision().await;
        for (method, path) in removed {
            let (status, headers, body) = admin
                .request(method.clone(), &path, &[], Some(json!({"name": "x"})))
                .await;
            assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{method} {path}: {body}");
            assert!(headers.contains_key(header::ALLOW), "{method} {path}");
        }
        assert_eq!(admin.revision().await, before);

        for path in [
            "/services".to_owned(),
            format!("/services/{service}"),
            routes,
            route.clone(),
            groups,
            group,
            format!("/services/{service}/plugins"),
            format!("{route}/plugins"),
            format!("/plugins/{plugin}"),
            format!("/services/{service}/versions"),
            format!("/services/{service}/versions/1.0.0"),
            format!("/services/{service}/replicas"),
        ] {
            get(admin, &path).await;
        }
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn deleting_a_service_removes_its_versions() -> TestResult {
    with_admin(async |admin| {
        let service = unique("orders");
        register(admin, &service, "web-a:0", "2.0.0", v2()).await;
        let (status, _) = admin
            .call(Method::DELETE, &format!("/services/{service}"), None)
            .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let (status, _) = admin
            .call(
                Method::GET,
                &format!("/services/{service}/versions/2.0.0"),
                None,
            )
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        // Registered again, any version becomes current.
        let body = register(admin, &service, "web-a:0", "1.0.0", v1()).await;
        assert_eq!(
            body,
            json!({"status": "current", "version": "1.0.0", "current_version": "1.0.0"})
        );
        let versions = get(admin, &format!("/services/{service}/versions")).await;
        assert_eq!(versions["data"].as_array().map(Vec::len), Some(1));
    })
    .await
}

/// Writes what the migration leaves for a legacy service: its rows, stored as the rules of
/// version `0.0.0`, which is current, and one `0.0.0` replica. The route accepts every
/// listener (`[]`), as legacy routes could.
async fn migrated_service(name: &str) -> Result<(), sea_orm::DbErr> {
    let db =
        vanguard_postgres::connect(&vanguard_config::DatabaseConfig::from_env().unwrap()).await?;
    let (service_id, route_id, group_id) = (new_id(), new_id(), new_id());
    let mut rules = ServiceRules {
        retries: 5,
        connect_timeout_ms: 60_000,
        write_timeout_ms: 60_000,
        read_timeout_ms: 60_000,
        plugins: Vec::new(),
        routes: vec![RouteRule {
            name: "legacy".into(),
            priority: 0,
            host: None,
            path_prefix: Some("/legacy".into()),
            methods: Vec::new(),
            headers: BTreeMap::new(),
            caller_group_id: None,
            strip_path: false,
            strip_prefix: None,
            preserve_host: false,
            listeners: Vec::new(),
            replica_groups: vec![ReplicaGroupRule {
                name: "primary".into(),
                priority: 0,
            }],
            plugins: Vec::new(),
            middleware: None,
        }],
        middleware: Vec::new(),
        provided_middleware: Vec::new(),
    };
    rules.normalize();
    let hash = rules.hash();
    services::Entity::insert(services::ActiveModel {
        id: Set(service_id.clone()),
        name: Set(name.to_owned()),
        ..Default::default()
    })
    .exec(&db)
    .await?;
    service_versions::Entity::insert(service_versions::ActiveModel {
        service_id: Set(service_id.clone()),
        version: Set("0.0.0".into()),
        rules: Set(serde_json::to_value(&rules).unwrap()),
        rules_hash: Set(hash.as_str().to_owned()),
        withdrawn: Set(false),
    })
    .exec(&db)
    .await?;
    services::Entity::update_many()
        .col_expr(
            services::Column::CurrentVersion,
            sea_orm::sea_query::Expr::value("0.0.0"),
        )
        .filter(services::Column::Id.eq(&service_id))
        .exec(&db)
        .await?;
    routes::Entity::insert(routes::ActiveModel {
        id: Set(route_id.clone()),
        service_id: Set(service_id.clone()),
        name: Set("legacy".into()),
        path_prefix: Set(Some("/legacy".into())),
        ..Default::default()
    })
    .exec(&db)
    .await?;
    replica_groups::Entity::insert(replica_groups::ActiveModel {
        id: Set(group_id.clone()),
        service_id: Set(service_id.clone()),
        route_id: Set(route_id),
        name: Set("primary".into()),
        priority: Set(0),
    })
    .exec(&db)
    .await?;
    replicas::Entity::insert(replicas::ActiveModel {
        service_id: Set(service_id.clone()),
        id: Set("web-old:0".into()),
        ip: Set(None),
        url: Set("http://legacy.internal:8080/".into()),
        weight: Set(1),
        version: Set("0.0.0".into()),
        groups: Set(vec!["primary".into()]),
        rules_hash: Set(hash.as_str().to_owned()),
        status: Set("current".into()),
        readiness_path: Set(None),
    })
    .exec(&db)
    .await?;
    replica_group_memberships::Entity::insert(replica_group_memberships::ActiveModel {
        service_id: Set(service_id),
        replica_id: Set("web-old:0".into()),
        replica_group_id: Set(group_id),
    })
    .exec(&db)
    .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn a_migrated_service_upgrades_at_its_first_versioned_registration() -> TestResult {
    with_admin(async |admin| {
        let service = unique("legacy");
        migrated_service(&service).await.expect("migrated rows");
        assert_eq!(current_version(admin, &service).await, "0.0.0");
        let legacy = get(admin, &format!("/services/{service}/routes/legacy")).await;
        assert_eq!(legacy["listeners"], json!([]));
        assert_eq!(status_of(admin, &service, "web-old:0").await, "current");

        // A 0.0.0 build with other rules, or a prerelease of it, does not replace them.
        let body = register(admin, &service, "web-pre:0", "0.0.0-rc.1", v1()).await;
        assert_eq!(body["status"], "outdated");
        let body = register(admin, &service, "web-same:0", "0.0.0", v1()).await;
        assert_eq!(body["status"], "conflict");
        assert_eq!(route_names(admin, &service).await, ["legacy"]);

        let body = register(admin, &service, "web-new:0", "1.0.0", v1()).await;
        assert_eq!(body["status"], "current");
        assert_eq!(current_version(admin, &service).await, "1.0.0");
        assert_eq!(route_names(admin, &service).await, ["orders"]);
        let route = get(admin, &format!("/services/{service}/routes/orders")).await;
        assert_eq!(route["listeners"], json!(["proxy"]));
        assert_eq!(status_of(admin, &service, "web-old:0").await, "outdated");
    })
    .await
}
