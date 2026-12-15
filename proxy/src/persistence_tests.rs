//! Configuration through PostgreSQL end to end: admin writes, revision notifications,
//! every worker adopting them, and a restart from what was persisted.

use super::{Gateway, ProxyConfig, routing::Reload, tests::exchange_raw};
use crate::upstream::testing::{Speaks, TestUpstream};
use std::{error::Error, net::SocketAddr, num::NonZeroUsize, time::Duration};
use tokio::{net::TcpListener, sync::oneshot, task::LocalSet, time::timeout};
use tokio_util::sync::CancellationToken;
use vanguard_config::DatabaseConfig;
use vanguard_sdk::{
    AdminClient, ReplicaDefinition, ReplicaDestination, ReplicaGroupDefinition, RouteDefinition,
    ServiceDefinition,
};

type TestResult = Result<(), Box<dyn Error>>;

/// Fresh connections, so the kernel spreads them across the gateway's workers.
const SAMPLES: usize = 60;

struct Fixture {
    admin: AdminClient,
    service: String,
    host: String,
    replica: String,
}

impl Fixture {
    /// The service: `/app` forwards to the replica; anything else on the host is answered
    /// `503` by a catch-all route, so no request of this test goes unmatched.
    fn definition(&self) -> ServiceDefinition {
        let route = |name: &str, prefix: &str, priority: i32, groups| RouteDefinition {
            name: name.into(),
            host: Some(self.host.clone()),
            path_prefix: Some(prefix.into()),
            priority,
            replica_groups: groups,
            ..RouteDefinition::default()
        };
        ServiceDefinition {
            routes: vec![
                route(
                    "app",
                    "/app",
                    10,
                    Some(vec![ReplicaGroupDefinition {
                        name: "g".into(),
                        priority: 0,
                    }]),
                ),
                route("rest", "/", 0, Some(Vec::new())),
            ],
            retries: Some(0),
            ..ServiceDefinition::default()
        }
    }

    async fn point_replica_at(&self, url: String) -> Result<(), Box<dyn Error>> {
        let service = self
            .admin
            .get_service(&self.service)
            .await?
            .ok_or("service registered")?;
        let group = service.group_id("app", "g").ok_or("group registered")?;
        self.admin
            .put_replica(
                &self.service,
                &self.replica,
                &ReplicaDefinition {
                    destination: ReplicaDestination::url(url),
                    weight: 1,
                    group_ids: vec![group.to_owned()],
                },
            )
            .await?;
        Ok(())
    }

    /// The forwarded path for one request on a fresh connection, or the status line.
    async fn probe(&self, proxy: SocketAddr) -> String {
        let request = format!(
            "GET /app HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
            self.host
        );
        let reply = exchange_raw(proxy, &request).await.unwrap_or_default();
        if !reply.starts_with("HTTP/1.1 200") {
            return reply.lines().next().unwrap_or_default().to_owned();
        }
        let json = reply
            .split_once("\r\n\r\n")
            .map(|(_, body)| body)
            .and_then(|body| body.find('{').map(|start| &body[start..]))
            .and_then(|body| body.rfind('}').map(|end| &body[..=end]))
            .unwrap_or_default();
        serde_json::from_str::<serde_json::Value>(json)
            .ok()
            .and_then(|value| value["uri"].as_str().map(str::to_owned))
            .unwrap_or_default()
    }

    /// Waits until `SAMPLES` fresh connections in a row are forwarded to `path`.
    async fn converged(&self, proxy: SocketAddr, path: &str) -> TestResult {
        timeout(Duration::from_secs(10), async {
            loop {
                let mut agreeing = 0;
                while agreeing < SAMPLES && self.probe(proxy).await == path {
                    agreeing += 1;
                }
                if agreeing == SAMPLES {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .map_err(|_| format!("workers did not all forward to {path}"))?;
        Ok(())
    }
}

/// Runs a two-worker gateway that follows the database until `stop` fires.
async fn gateway(
    stopped: oneshot::Receiver<()>,
) -> Result<(SocketAddr, impl Future<Output = std::io::Result<()>>), Box<dyn Error>> {
    let config = ProxyConfig {
        proxy_addr: ([127, 0, 0, 1], 0).into(),
        admin_addr: None,
        proxy_workers: NonZeroUsize::new(2).unwrap(),
        ..ProxyConfig::default()
    };
    let (snapshot, reload) = Reload::start(&DatabaseConfig::for_proxy()?).await?;
    let gateway = Gateway::bind(&config).await?;
    let proxy = gateway.proxy_addr()?;
    let serving = gateway.serve(snapshot, Default::default(), Some(reload), async {
        let _ = stopped.await;
        Ok(())
    });
    Ok((proxy, serving))
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn workers_follow_registrations_rollbacks_and_restarts() -> TestResult {
    LocalSet::new()
        .run_until(async {
            let a = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            let b = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            let admin_listener = TcpListener::bind("127.0.0.1:0").await?;
            let admin_addr = admin_listener.local_addr()?;
            let admin_stop = CancellationToken::new();
            let admin_task =
                tokio::task::spawn_local(vanguard_admin::serve(admin_listener, admin_stop.clone()));
            let id = ulid::Ulid::generate().to_string().to_lowercase();
            let fixture = Fixture {
                admin: AdminClient::new(&format!("http://{admin_addr}"))?,
                service: format!("e2e-{id}"),
                host: format!("e2e-{id}.test"),
                replica: ulid::Ulid::generate().to_string(),
            };

            // Registered before any gateway runs: the first one starts from it.
            let first = fixture
                .admin
                .put_service(&fixture.service, &fixture.definition())
                .await?;
            fixture
                .point_replica_at(format!("http://{}/a", a.addr))
                .await?;

            let (stop, stopped) = oneshot::channel();
            let (proxy, serving) = gateway(stopped).await?;
            let checks = async {
                fixture.converged(proxy, "/a/app").await?;

                // Repeating the registration keeps IDs and memberships.
                let again = fixture
                    .admin
                    .put_service(&fixture.service, &fixture.definition())
                    .await?;
                assert_eq!(again.group_id("app", "g"), first.group_id("app", "g"));
                fixture.converged(proxy, "/a/app").await?;

                // A new destination reaches every worker, and so does rolling it back.
                fixture
                    .point_replica_at(format!("http://{}/b", b.addr))
                    .await?;
                fixture.converged(proxy, "/b/app").await?;
                fixture
                    .point_replica_at(format!("http://{}/a", a.addr))
                    .await?;
                fixture.converged(proxy, "/a/app").await?;
                let _ = stop.send(());
                Ok::<_, Box<dyn Error>>(())
            };
            let (served, checked) = tokio::join!(serving, checks);
            served?;
            checked?;

            // A restarted gateway serves the persisted configuration at once.
            let (stop, stopped) = oneshot::channel();
            let (proxy, serving) = gateway(stopped).await?;
            let checks = async {
                assert_eq!(fixture.probe(proxy).await, "/a/app");
                fixture.converged(proxy, "/a/app").await?;
                let _ = stop.send(());
                Ok::<_, Box<dyn Error>>(())
            };
            let (served, checked) = tokio::join!(serving, checks);
            served?;
            checked?;

            fixture.admin.delete_service(&fixture.service).await?;
            admin_stop.cancel();
            admin_task.await??;
            Ok(())
        })
        .await
}
