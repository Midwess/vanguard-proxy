//! Replica IDs, the `Vanguard-Replica-Id` header, and the instance endpoints through the
//! real admin listener. Needs a migrated test database.

mod support;

use hyper::{Method, StatusCode, header};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use support::{Admin, TestResult, with_admin};

const HEADER: &str = "vanguard-replica-id";

/// A replica ID no earlier run used, so instance-wide reads see only this test's rows.
fn unique_id(prefix: &str) -> String {
    format!(
        "{prefix}-{}:0",
        ulid::Ulid::generate().to_string().to_lowercase()
    )
}

/// Adds replica group `primary` to the service's `checkout` route and returns its ID.
async fn group(admin: &Admin, service: &str) -> String {
    let (status, body) = admin
        .call(
            Method::PUT,
            &format!("/services/{service}/routes/checkout/replica-groups/primary"),
            Some(json!({"priority": 10})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body["id"].as_str().expect("group ID").to_owned()
}

async fn register(
    admin: &Admin,
    service: &str,
    replica: &str,
    headers: &[(&str, &str)],
    body: Value,
) -> (StatusCode, Value) {
    let (status, _, body) = admin
        .request(
            Method::PUT,
            &format!("/services/{service}/replicas/{replica}"),
            headers,
            Some(body),
        )
        .await;
    (status, body)
}

async fn replica(admin: &Admin, service: &str, replica: &str) -> (StatusCode, Value) {
    admin
        .call(
            Method::GET,
            &format!("/services/{service}/replicas/{replica}"),
            None,
        )
        .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn registers_client_chosen_replica_ids() -> TestResult {
    with_admin(async |admin| {
        let service = admin.service().await;
        let base = unique_id("pod");
        let longest = format!("{base}-{}", "a".repeat(127 - base.len()));
        let longest = longest.as_str();
        assert_eq!(longest.len(), 128);
        let ulid = ulid::Ulid::generate().to_string();
        let pod = "orders-7d9f8b6c5-x2x4q";
        for id in ["web-7f9c4:0", longest, &ulid, pod] {
            let (status, body) = register(
                admin,
                &service,
                id,
                &[],
                json!({"port": 8080, "group_ids": []}),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{id}: {body}");
            assert_eq!(body["id"], id);
            let (status, body) = replica(admin, &service, id).await;
            assert_eq!(status, StatusCode::OK, "{id}: {body}");
            assert_eq!(body["id"], id);
        }

        let before = admin.revision().await;
        let too_long = "a".repeat(129);
        for id in [too_long.as_str(), "a~b", "a%20b", "..", "."] {
            let (status, body) = register(
                admin,
                &service,
                id,
                &[],
                json!({"port": 8080, "group_ids": []}),
            )
            .await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{id}: {body}");
            if id.len() > 2 {
                assert_eq!(body["message"], "invalid replica ID", "{id}");
            }
        }
        assert_eq!(admin.revision().await, before);
        let (status, list) = admin
            .call(Method::GET, &format!("/services/{service}/replicas"), None)
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(list["data"].as_array().map(Vec::len), Some(4), "{list}");
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn pages_replicas_across_ids_with_a_colon() -> TestResult {
    with_admin(async |admin| {
        let service = admin.service().await;
        let expected = ["web-a:0", "web-b:0", "web-c:0"];
        for id in expected {
            let (status, body) = register(
                admin,
                &service,
                id,
                &[],
                json!({"port": 8080, "group_ids": []}),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{body}");
        }

        let mut seen = Vec::new();
        let mut next = Some(format!("/services/{service}/replicas?size=1"));
        while let Some(path) = next.take() {
            let (status, page) = admin.call(Method::GET, &path, None).await;
            assert_eq!(status, StatusCode::OK, "{path}: {page}");
            for row in page["data"].as_array().expect("data") {
                seen.push(row["id"].as_str().expect("id").to_owned());
            }
            next = page["next"].as_str().map(str::to_owned);
            assert!(seen.len() <= expected.len(), "{seen:?}");
        }
        assert_eq!(seen, expected);
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn replica_writes_require_a_matching_header_when_present() -> TestResult {
    with_admin(async |admin| {
        let service = admin.service().await;
        let id = unique_id("web");
        let other = unique_id("web");
        let path = format!("/services/{service}/replicas/{id}");
        let body = json!({"port": 8080, "group_ids": []});

        // Absent, then matching.
        let (status, created) = register(admin, &service, &id, &[], body.clone()).await;
        assert_eq!(status, StatusCode::OK, "{created}");
        let (status, _) = register(admin, &service, &id, &[(HEADER, &id)], body.clone()).await;
        assert_eq!(status, StatusCode::OK);
        for headers in [&[][..], &[(HEADER, id.as_str())][..]] {
            let (status, _, patched) = admin
                .request(Method::PATCH, &path, headers, Some(json!({"weight": 3})))
                .await;
            assert_eq!(status, StatusCode::OK, "{patched}");
            assert_eq!(patched["weight"], 3);
        }

        // Mismatching: refused before any change, even with an invalid body.
        let before = admin.revision().await;
        let (_, stored) = replica(admin, &service, &id).await;
        let mismatch = [(HEADER, other.as_str())];
        let (status, refused) = register(
            admin,
            &service,
            &id,
            &mismatch,
            json!({"port": 9090, "group_ids": []}),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{refused}");
        assert_eq!(
            refused["message"],
            "Vanguard-Replica-Id does not match the replica in the path"
        );
        let (status, _, refused) = admin
            .request(Method::PATCH, &path, &mismatch, Some(json!({"weight": 7})))
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{refused}");
        let (status, _, refused) = admin.request(Method::DELETE, &path, &mismatch, None).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{refused}");
        for method in [Method::PUT, Method::PATCH] {
            let (status, _, refused) = admin
                .request_raw(method.clone(), &path, &mismatch, "{not json")
                .await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{method}: {refused}");
        }
        assert_eq!(admin.revision().await, before);
        assert_eq!(
            replica(admin, &service, &id).await,
            (StatusCode::OK, stored)
        );

        // Malformed: 400 on a write, ignored on a read.
        for malformed in ["a b", ""] {
            let (status, _, refused) = admin
                .request(
                    Method::PATCH,
                    &path,
                    &[(HEADER, malformed)],
                    Some(json!({"weight": 7})),
                )
                .await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{refused}");
            assert_eq!(refused["message"], "invalid Vanguard-Replica-Id header");
        }
        let (status, _, refused) = admin
            .request(
                Method::PUT,
                &format!("/services/{service}"),
                &[(HEADER, "a b")],
                Some(json!({"routes": [{"name": "checkout"}, {"name": "refunds"}]})),
            )
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{refused}");
        assert_eq!(admin.revision().await, before);
        for header in ["a b", other.as_str()] {
            let (status, _, read) = admin
                .request(Method::GET, &path, &[(HEADER, header)], None)
                .await;
            assert_eq!(status, StatusCode::OK, "{read}");
            assert_eq!(read["id"], id.as_str());
        }

        // Writes outside replica paths accept any valid header.
        let (status, _, _) = admin
            .request(
                Method::PATCH,
                &format!("/services/{service}"),
                &[(HEADER, other.as_str())],
                Some(json!({"retries": 2})),
            )
            .await;
        assert_eq!(status, StatusCode::OK);

        for headers in [&[][..], &[(HEADER, id.as_str())][..]] {
            let (status, _, _) = admin.request(Method::DELETE, &path, headers, None).await;
            assert_eq!(status, StatusCode::NO_CONTENT);
            assert_eq!(replica(admin, &service, &id).await.0, StatusCode::NOT_FOUND);
            if headers.is_empty() {
                let (status, _) = register(admin, &service, &id, &[], body.clone()).await;
                assert_eq!(status, StatusCode::OK);
            }
        }
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn lists_every_registration_of_an_instance() -> TestResult {
    with_admin(async |admin| {
        let orders = admin.service().await;
        let billing = admin.service().await;
        let group = group(admin, &billing).await;
        let id = unique_id("web");
        let (status, _) = register(
            admin,
            &orders,
            &id,
            &[(HEADER, &id)],
            json!({"port": 8080, "weight": 2, "group_ids": []}),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = register(
            admin,
            &billing,
            &id,
            &[(HEADER, &id)],
            json!({"detect_ip": false, "url": "http://billing.internal:9000/base", "group_ids": [group]}),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, listed) = admin
            .call(Method::GET, &format!("/replicas/{id}"), None)
            .await;
        assert_eq!(status, StatusCode::OK, "{listed}");
        assert_eq!(listed["id"], id.as_str());
        let registrations = listed["registrations"].as_array().expect("registrations");
        assert_eq!(registrations.len(), 2, "{listed}");
        let names: Vec<_> = registrations.iter().map(|r| r["service"].clone()).collect();
        let mut sorted = [orders.clone(), billing.clone()];
        sorted.sort();
        assert_eq!(names, sorted.map(Value::from));
        for registration in registrations {
            assert_eq!(registration["id"], id.as_str());
            assert!(registration["service_id"].is_string());
            if registration["service"] == orders.as_str() {
                assert_eq!(registration["url"], "http://127.0.0.1:8080/");
                assert_eq!(registration["port"], 8080);
                assert_eq!(registration["detect_ip"], true);
                assert_eq!(registration["weight"], 2);
                assert_eq!(registration["group_ids"], json!([]));
            } else {
                assert_eq!(registration["url"], "http://billing.internal:9000/base");
                assert_eq!(registration["detect_ip"], false);
                assert_eq!(registration["weight"], 1);
                assert_eq!(registration["group_ids"], json!([group]));
            }
        }

        let (status, missing) = admin
            .call(
                Method::GET,
                &format!("/replicas/{}", unique_id("web")),
                None,
            )
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{missing}");
        assert_eq!(missing["message"], "replica not found");
        let (status, _) = admin.call(Method::GET, "/replicas/a~b", None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn removes_an_instance_from_every_service() -> TestResult {
    with_admin(async |admin| {
        let orders = admin.service().await;
        let billing = admin.service().await;
        let orders_group = group(admin, &orders).await;
        let billing_group = group(admin, &billing).await;
        let id = unique_id("web");
        let other = unique_id("web");
        for (service, group) in [(&orders, &orders_group), (&billing, &billing_group)] {
            for replica in [&id, &other] {
                let (status, body) = register(
                    admin,
                    service,
                    replica,
                    &[],
                    json!({"port": 8080, "group_ids": [group]}),
                )
                .await;
                assert_eq!(status, StatusCode::OK, "{body}");
            }
        }

        let before = admin.revision().await;
        let path = format!("/replicas/{id}");
        let (status, _, refused) = admin
            .request(Method::DELETE, &path, &[(HEADER, other.as_str())], None)
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{refused}");
        assert_eq!(admin.revision().await, before);
        assert_eq!(
            admin.call(Method::GET, &path, None).await.1["registrations"]
                .as_array()
                .map(Vec::len),
            Some(2)
        );

        let (status, _, body) = admin
            .request(Method::DELETE, &path, &[(HEADER, id.as_str())], None)
            .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
        assert_eq!(admin.revision().await, before + 1);
        for service in [&orders, &billing] {
            assert_eq!(replica(admin, service, &id).await.0, StatusCode::NOT_FOUND);
            let (status, kept) = replica(admin, service, &other).await;
            assert_eq!(status, StatusCode::OK, "{kept}");
            assert_eq!(kept["group_ids"].as_array().map(Vec::len), Some(1));
            let (status, _) = admin
                .call(Method::GET, &format!("/services/{service}"), None)
                .await;
            assert_eq!(status, StatusCode::OK);
        }
        assert_eq!(
            admin.call(Method::GET, &path, None).await.0,
            StatusCode::NOT_FOUND
        );

        let (status, _, body) = admin.request(Method::DELETE, &path, &[], None).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert_eq!(body["message"], "replica not found");
        assert_eq!(admin.revision().await, before + 1);

        let (status, _, _) = admin
            .request(Method::DELETE, "/replicas/..", &[], None)
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn refuses_post_with_the_id_in_the_body() -> TestResult {
    with_admin(async |admin| {
        let service = admin.service().await;
        let id = unique_id("web");
        let before = admin.revision().await;
        let (status, headers, body) = admin
            .request(
                Method::POST,
                &format!("/services/{service}/replicas"),
                &[],
                Some(json!({"id": id, "port": 8080, "group_ids": []})),
            )
            .await;
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{body}");
        assert_eq!(body["message"], "method not allowed");
        let allowed: BTreeSet<_> = headers
            .get(header::ALLOW)
            .and_then(|value| value.to_str().ok())
            .map(|value| {
                value
                    .split(',')
                    .map(|method| method.trim().to_owned())
                    .collect()
            })
            .unwrap_or_default();
        assert_eq!(allowed, BTreeSet::from(["GET".to_owned()]));
        assert_eq!(admin.revision().await, before);
        assert_eq!(replica(admin, &service, &id).await.0, StatusCode::NOT_FOUND);
    })
    .await
}
