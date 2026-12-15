//! Live proxy instances through the real admin listener. Needs a migrated test database.

mod support;

use hyper::{Method, StatusCode};
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter};
use serde_json::Value;
use std::{net::IpAddr, time::Duration};
use support::{TestResult, with_admin};
use vanguard_config::DatabaseConfig;
use vanguard_postgres::{
    DatabaseConnection,
    instances::{self, Registration},
    models::proxy_instances::{Column, Entity},
    new_id,
};

async fn database() -> DatabaseConnection {
    vanguard_postgres::connect(&DatabaseConfig::from_env().unwrap())
        .await
        .unwrap()
}

async fn register(db: &DatabaseConnection, region: &str, address: &str) -> Registration {
    let instance = Registration {
        id: new_id(),
        railway_replica_id: None,
        region: region.into(),
        address: address.parse::<IpAddr>().unwrap(),
        http_port: 8000,
        https_port: None,
    };
    instances::heartbeat(db, &instance).await.unwrap();
    instance
}

fn ids(body: &Value) -> Vec<&str> {
    body["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|instance| instance["id"].as_str().unwrap())
        .collect()
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn lists_live_instances_by_region() -> TestResult {
    let db = database().await;
    let (west, east) = (format!("test-{}", new_id()), format!("test-{}", new_id()));
    let mut in_west = [
        register(&db, &west, "fd12::1").await,
        register(&db, &west, "fd12::2").await,
    ];
    in_west.sort_by(|a, b| a.id.cmp(&b.id));
    let in_east = register(&db, &east, "10.0.0.3").await;
    with_admin(async |admin| {
        let (status, body) = admin
            .call(
                Method::GET,
                &format!("/proxy-instances?region={west}"),
                None,
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(ids(&body), [in_west[0].id.as_str(), in_west[1].id.as_str()]);
        let first = &body["data"][0];
        assert_eq!(first["region"], west.as_str());
        assert_eq!(first["http_port"], 8000);
        assert_eq!(first["https_port"], Value::Null);
        assert!(first["started_at"].as_str().is_some());

        let (_, everywhere) = admin.call(Method::GET, "/proxy-instances", None).await;
        let everywhere = ids(&everywhere);
        assert!(everywhere.contains(&in_east.id.as_str()));
        assert!(everywhere.contains(&in_west[0].id.as_str()));

        let (status, _) = admin
            .call(Method::GET, "/proxy-instances?region=", None)
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    })
    .await?;
    for instance in in_west.iter().chain([&in_east]) {
        instances::deregister(&db, &instance.id).await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn expired_instances_are_not_listed() -> TestResult {
    let db = database().await;
    let region = format!("test-{}", new_id());
    let running = register(&db, &region, "fd12::1").await;
    let crashed = register(&db, &region, "fd12::2").await;
    Entity::update_many()
        .col_expr(
            Column::HeartbeatAt,
            instances::ago(instances::LEASE + Duration::from_secs(1)),
        )
        .filter(Column::Id.eq(crashed.id.as_str()))
        .exec(&db)
        .await?;
    with_admin(async |admin| {
        let (_, body) = admin
            .call(
                Method::GET,
                &format!("/proxy-instances?region={region}"),
                None,
            )
            .await;
        assert_eq!(ids(&body), [running.id.as_str()]);
    })
    .await?;
    for instance in [&running, &crashed] {
        instances::deregister(&db, &instance.id).await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn an_unchanged_list_answers_not_modified() -> TestResult {
    let db = database().await;
    let region = format!("test-{}", new_id());
    let first = register(&db, &region, "fd12::1").await;
    let path = format!("/proxy-instances?region={region}");
    let mut second = None;
    with_admin(async |admin| {
        let (status, headers, _) = admin.request(Method::GET, &path, &[], None).await;
        assert_eq!(status, StatusCode::OK);
        let tag = headers["etag"].to_str().unwrap().to_owned();

        // A heartbeat is not a change.
        instances::heartbeat(&db, &first).await.unwrap();
        let (status, headers, body) = admin
            .request(Method::GET, &path, &[("if-none-match", &tag)], None)
            .await;
        assert_eq!(status, StatusCode::NOT_MODIFIED);
        assert_eq!(headers["etag"], tag.as_str());
        assert_eq!(body, Value::Null);

        // A new instance is.
        second = Some(register(&db, &region, "fd12::2").await);
        let (status, headers, body) = admin
            .request(Method::GET, &path, &[("if-none-match", &tag)], None)
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_ne!(headers["etag"], tag.as_str());
        assert_eq!(ids(&body).len(), 2);
    })
    .await?;
    instances::deregister(&db, &first.id).await?;
    if let Some(second) = second {
        instances::deregister(&db, &second.id).await?;
    }
    Ok(())
}
