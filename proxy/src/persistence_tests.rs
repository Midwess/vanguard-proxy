//! Configuration through PostgreSQL end to end: startup registrations of versioned
//! rules, revision notifications, every worker adopting the current version, an operator
//! moving it back, and a restart from what was persisted.

use super::{Gateway, ProxyConfig, routing::Reload, tests::exchange_raw};
use crate::upstream::testing::{Speaks, TestUpstream};
use std::{error::Error, net::SocketAddr, num::NonZeroUsize, time::Duration};
use tokio::{net::TcpListener, sync::oneshot, task::LocalSet, time::timeout};
use tokio_util::sync::CancellationToken;
use vanguard_config::DatabaseConfig;
use vanguard_sdk::{
    AdminClient, Registration, ReplicaDefinition, ReplicaDestination, ReplicaGroupDefinition,
    ReplicaStatus, RouteDefinition, ServiceRules,
};

type TestResult = Result<(), Box<dyn Error>>;

/// Fresh connections, so the kernel spreads them across the gateway's workers.
const SAMPLES: usize = 60;

struct Fixture {
    admin_addr: SocketAddr,
    id: String,
    service: String,
    host: String,
}

impl Fixture {
    /// The rules of every version: `/app` forwards to the replicas in group `g`; anything
    /// else on the host is answered `503` by a catch-all route, so no request of this test
    /// goes unmatched. Both routes are internal, which is the listener the gateway serves.
    fn rules(&self) -> ServiceRules {
        let route = |name: &str, prefix: &str, priority: i32, groups| RouteDefinition {
            name: name.into(),
            host: Some(self.host.clone()),
            path_prefix: Some(prefix.into()),
            priority,
            replica_groups: groups,
            ..RouteDefinition::default()
        };
        ServiceRules {
            routes: vec![
                route(
                    "app",
                    "/app",
                    10,
                    vec![ReplicaGroupDefinition {
                        name: "g".into(),
                        priority: 0,
                    }],
                ),
                route("rest", "/", 0, Vec::new()),
            ],
            retries: Some(0),
            ..ServiceRules::default()
        }
    }

    /// The client of replica `replica` (`a` or `b`).
    fn client(&self, replica: &str) -> Result<AdminClient, Box<dyn Error>> {
        Ok(AdminClient::new(
            &format!("http://{}", self.admin_addr),
            &format!("e2e-{}-{replica}:0", self.id),
        )?)
    }

    /// Registers replica `replica` at `version`, forwarding to `url`.
    async fn register(
        &self,
        replica: &str,
        version: &str,
        url: String,
    ) -> Result<Registration, Box<dyn Error>> {
        Ok(self
            .client(replica)?
            .register(
                &self.service,
                version,
                &self.rules(),
                &ReplicaDefinition {
                    destination: ReplicaDestination::url(url),
                    weight: 1,
                    groups: vec!["g".into()],
                    readiness_path: None,
                },
            )
            .await?)
    }

    /// The operator call that moves the current version.
    async fn move_to(&self, version: &str) -> TestResult {
        let body = format!(r#"{{"version":"{version}"}}"#);
        let request = format!(
            "PUT /services/{}/current-version HTTP/1.1\r\nHost: admin\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            self.service,
            body.len()
        );
        let reply = exchange_raw(self.admin_addr, &request).await?;
        if !reply.starts_with("HTTP/1.1 200") {
            return Err(format!("move to {version} refused: {reply}").into());
        }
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
async fn workers_follow_the_current_version_moves_and_restarts() -> TestResult {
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
                admin_addr,
                service: format!("e2e-{id}"),
                host: format!("e2e-{id}.test"),
                id,
            };
            let at_a = format!("http://{}/a", a.addr);
            let at_b = format!("http://{}/b", b.addr);

            // Registered before any gateway runs: the first one starts from it.
            let first = fixture.register("a", "1.0.0", at_a.clone()).await?;
            assert_eq!(first.status, ReplicaStatus::Current);
            let routes = |service: vanguard_sdk::Service| -> Vec<String> {
                service.routes.into_iter().map(|route| route.id).collect()
            };
            let reader = fixture.client("a")?;
            let ids = routes(
                reader
                    .get_service(&fixture.service)
                    .await?
                    .ok_or("registered")?,
            );

            let (stop, stopped) = oneshot::channel();
            let (proxy, serving) = gateway(stopped).await?;
            let checks = async {
                fixture.converged(proxy, "/a/app").await?;

                // Repeating the registration keeps route IDs and memberships.
                let again = fixture.register("a", "1.0.0", at_a.clone()).await?;
                assert_eq!(again.status, ReplicaStatus::Current);
                let service = reader
                    .get_service(&fixture.service)
                    .await?
                    .ok_or("registered")?;
                assert_eq!(routes(service), ids);
                fixture.converged(proxy, "/a/app").await?;

                // A higher version takes new requests; the older replica gets none.
                let v2 = fixture.register("b", "2.0.0", at_b.clone()).await?;
                assert_eq!(v2.status, ReplicaStatus::Current);
                fixture.converged(proxy, "/b/app").await?;

                // The older replica restarting stays outdated, and traffic stays on v2.
                let restarted = fixture.register("a", "1.0.0", at_a.clone()).await?;
                assert_eq!(restarted.status, ReplicaStatus::Outdated);
                fixture.converged(proxy, "/b/app").await?;

                // An operator moves back: traffic returns to the v1 replica.
                fixture.move_to("1.0.0").await?;
                fixture.converged(proxy, "/a/app").await?;
                let withdrawn = fixture.register("b", "2.0.0", at_b.clone()).await?;
                assert_eq!(withdrawn.status, ReplicaStatus::Conflict);
                fixture.converged(proxy, "/a/app").await?;
                let _ = stop.send(());
                Ok::<_, Box<dyn Error>>(())
            };
            let (served, checked) = tokio::join!(serving, checks);
            served?;
            checked?;

            // A restarted gateway serves the persisted current version at once.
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

            reader.delete_service(&fixture.service).await?;
            admin_stop.cancel();
            admin_task.await??;
            Ok(())
        })
        .await
}

/// The migrated signing key end to end: the SDK's registration carries it, the app serves
/// with a hello verifier built from that registration, and the connection a gateway
/// following PostgreSQL opens passes its hello.
#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn a_forward_verifies_with_the_verifier_built_from_the_registration() -> TestResult {
    use axum::{Extension, Router, routing::get};
    use vanguard_sdk::{ConnectionHello, HelloVerifier};

    LocalSet::new()
        .run_until(async {
            let admin_listener = TcpListener::bind("127.0.0.1:0").await?;
            let admin_addr = admin_listener.local_addr()?;
            let admin_stop = CancellationToken::new();
            let admin_task =
                tokio::task::spawn_local(vanguard_admin::serve(admin_listener, admin_stop.clone()));
            let id = ulid::Ulid::generate().to_string().to_lowercase();
            let fixture = Fixture {
                admin_addr,
                service: format!("e2e-{id}"),
                host: format!("e2e-{id}.test"),
                id,
            };

            // The app registers at startup, then serves with the verifier from the result.
            let app_listener = TcpListener::bind("127.0.0.1:0").await?;
            let app_addr = app_listener.local_addr()?;
            let registration = fixture
                .register("signed", "1.0.0", format!("http://{app_addr}/"))
                .await?;
            assert_eq!(registration.status, ReplicaStatus::Current);
            assert!(!registration.signing_keys.is_empty(), "the migrated key");
            let verifier = HelloVerifier::new(&fixture.client("signed")?, &registration)?;
            let app = Router::new().route(
                "/app",
                get(
                    |Extension(hello): Extension<ConnectionHello>,
                     headers: axum::http::HeaderMap| async move {
                        serde_json::json!({
                            "service": hello.service(),
                            "version": hello.version(),
                            "route": headers["vanguard-route"].to_str().unwrap(),
                            "key_generation": hello.key_generation(),
                        })
                        .to_string()
                    },
                ),
            );
            tokio::spawn(vanguard_sdk::serve(
                vanguard_sdk::VanguardListener::from_tokio(app_listener, verifier)?,
                app,
            ));

            let (stop, stopped) = oneshot::channel();
            let (proxy, serving) = gateway(stopped).await?;
            let checks = async {
                let request = format!(
                    "GET /app HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
                    fixture.host
                );
                let reply = timeout(Duration::from_secs(10), async {
                    loop {
                        let reply = exchange_raw(proxy, &request).await.unwrap_or_default();
                        if reply.starts_with("HTTP/1.1 200") {
                            return reply;
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .map_err(|_| "the forward's connection hello never verified")?;
                let body = reply.split_once("\r\n\r\n").map_or("", |(_, body)| body);
                let start = body.find('{').ok_or("a JSON body")?;
                let end = body.rfind('}').ok_or("a JSON body")?;
                let seen: serde_json::Value = serde_json::from_str(&body[start..=end])?;
                assert_eq!(seen["service"], fixture.service.as_str());
                assert_eq!(seen["version"], "1.0.0");
                assert_eq!(seen["route"], "app");
                let generation = seen["key_generation"].as_u64().ok_or("a generation")?;
                assert!(
                    registration
                        .signing_keys
                        .iter()
                        .any(|key| u64::from(key.generation) == generation),
                    "{generation}"
                );
                // The same app refuses a connection that did not come from Vanguard
                // without answering it.
                let direct =
                    format!("GET /app HTTP/1.1\r\nHost: {app_addr}\r\nConnection: close\r\n\r\n");
                let reply = exchange_raw(app_addr, &direct).await.unwrap_or_default();
                let refusal = crate::hello::testing::refusal(2);
                assert_eq!(reply.as_bytes(), refusal, "{reply:?}");
                let _ = stop.send(());
                Ok::<_, Box<dyn Error>>(())
            };
            let (served, checked) = tokio::join!(serving, checks);
            served?;
            checked?;

            fixture
                .client("signed")?
                .delete_service(&fixture.service)
                .await?;
            admin_stop.cancel();
            admin_task.await??;
            Ok(())
        })
        .await
}
