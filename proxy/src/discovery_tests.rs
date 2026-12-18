//! Discovery end to end: a gateway registers itself, the admin API lists it, and an SDK
//! client finds it by region, skipping a stale row of a stopped instance on the way.

use crate::{
    Gateway,
    registry::Registry,
    routing::Snapshot,
    upstream::testing::{Speaks, TestUpstream},
};
use http_body_util::BodyExt;
use hyper::{Request, StatusCode, body::Bytes};
use std::{error::Error, net::SocketAddr, time::Duration};
use tokio::{net::TcpListener, task::LocalSet};
use vanguard_config::{DatabaseConfig, ProxyConfig};
use vanguard_postgres::{
    instances::{self, Registration},
    models::{replica_group_memberships, replica_groups, replicas, routes, services},
    new_id,
    routing::SnapshotRows,
};
use vanguard_sdk::{DirectoryOptions, GatewayHttp, ProxyDirectory};

fn snapshot(upstream: SocketAddr) -> Snapshot {
    Snapshot::compile(SnapshotRows {
        revision: 1,
        services: vec![services::Model {
            retries: 0,
            ..crate::fixtures::service()
        }],
        routes: vec![routes::Model {
            id: "discovery".into(),
            name: "discovery".into(),
            path_prefix: Some("/".into()),
            ..crate::fixtures::route()
        }],
        replica_groups: vec![replica_groups::Model {
            id: "discovery".into(),
            service_id: "service".into(),
            route_id: "discovery".into(),
            name: "g".into(),
            priority: 0,
        }],
        replicas: vec![replicas::Model {
            readiness_path: None,
            service_id: "service".into(),
            id: "upstream".into(),
            ip: None,
            url: format!("http://{upstream}/"),
            weight: 1,
            ..crate::fixtures::replica()
        }],
        memberships: vec![replica_group_memberships::Model {
            service_id: "service".into(),
            replica_id: "upstream".into(),
            replica_group_id: "discovery".into(),
        }],
        signing_key: Some(crate::fixtures::signing_key_row()),
        ..Default::default()
    })
    .unwrap()
}

fn registration(region: &str, address: SocketAddr) -> Registration {
    Registration {
        id: new_id(),
        railway_replica_id: None,
        region: region.into(),
        address: address.ip(),
        http_port: address.port(),
        https_port: None,
    }
}

#[tokio::test]
#[ignore = "requires a dedicated migrated PostgreSQL test database; set DATABASE_URL"]
async fn an_sdk_client_reaches_a_registered_gateway_by_region() -> Result<(), Box<dyn Error>> {
    std::env::var("DATABASE_URL")?;
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            let db = vanguard_postgres::connect(&DatabaseConfig::from_env()?).await?;
            let region = format!("test-{}", new_id());
            // A stopped instance whose lease has not expired yet: nothing listens there.
            let refusing = TcpListener::bind("127.0.0.1:0").await?.local_addr()?;
            let stopped = registration(&region, refusing);
            instances::heartbeat(&db, &stopped).await?;

            let gateway = Gateway::bind(&ProxyConfig {
                proxy_addr: ([127, 0, 0, 1], 0).into(),
                admin_addr: Some(([127, 0, 0, 1], 0).into()),
                ..ProxyConfig::default()
            })
            .await?;
            let admin = gateway.admin_addr()?.expect("admin enabled");
            let running = registration(&region, gateway.proxy_addr()?);
            let running_id = running.id.clone();
            let (shutdown, signal) = tokio::sync::oneshot::channel::<()>();
            let serving = gateway
                .register(Some(Registry::new(db.clone(), running)))
                .serve(snapshot(upstream.addr), Default::default(), None, async {
                    let _ = signal.await;
                    Ok(())
                });
            let checks = async {
                let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
                while instances::live(&db, Some(&region)).await.unwrap().len() < 2
                    && tokio::time::Instant::now() < deadline
                {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                let directory = ProxyDirectory::new(
                    &format!("http://{admin}"),
                    DirectoryOptions {
                        region: Some(region.clone()),
                        ..DirectoryOptions::default()
                    },
                )
                .unwrap();
                let client = GatewayHttp::new(directory);
                let mut statuses = Vec::new();
                for index in 0..10 {
                    let request = Request::get(format!("/discovery/echo?n={index}"))
                        .header("host", "client.example")
                        .body(Bytes::new())
                        .unwrap();
                    let response = client.send(request).await.unwrap();
                    statuses.push(response.status());
                    let body = response.into_body().collect().await.unwrap().to_bytes();
                    let seen: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    assert_eq!(seen["uri"], format!("/discovery/echo?n={index}"));
                }
                let _ = shutdown.send(());
                statuses
            };
            let (served, statuses) = tokio::join!(serving, checks);
            served?;
            assert!(statuses.iter().all(|status| *status == StatusCode::OK));
            assert_eq!(upstream.observed.requests.get(), 10);
            // The gateway left the registry on shutdown; the stale row is still listed.
            let live: Vec<String> = instances::live(&db, Some(&region))
                .await?
                .into_iter()
                .map(|row| row.id)
                .collect();
            assert_eq!(live, std::slice::from_ref(&stopped.id));
            assert!(!live.contains(&running_id));
            instances::deregister(&db, &stopped.id).await?;
            Ok(())
        })
        .await
}
