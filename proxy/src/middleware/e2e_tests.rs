//! Named middleware end to end: two providers built with the SDK and one consumer register
//! through the real admin, and a gateway that follows PostgreSQL calls the chain through
//! its real listener.

use crate::{
    Gateway, ProxyConfig,
    routing::Reload,
    tests::exchange_raw,
    upstream::testing::{Speaks, TestUpstream},
};
use axum::{
    Router,
    extract::Request,
    http::{HeaderValue, header::SET_COOKIE},
    middleware::{self, Next},
    response::Response,
};
use std::{
    error::Error,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{net::TcpListener, sync::oneshot, task::LocalSet, time::timeout};
use tokio_util::sync::CancellationToken;
use tower::ServiceBuilder;
use vanguard_config::DatabaseConfig;
use vanguard_sdk::{
    AdminClient, HelloVerifier, NamedMiddleware, Registration, ReplicaDefinition,
    ReplicaDestination, ReplicaGroupDefinition, ReplicaStatus, RouteDefinition, ServiceRules,
    middleware::callback,
};

type TestResult = Result<(), Box<dyn Error>>;

/// Which middleware replica answered, in call order.
type Calls = Arc<Mutex<Vec<String>>>;

fn group() -> Vec<ReplicaGroupDefinition> {
    vec![ReplicaGroupDefinition {
        name: "g".into(),
        priority: 0,
    }]
}

/// One replica of a provider: an SDK app serving `declared` beside its own API.
struct ProviderReplica {
    addr: SocketAddr,
    stop: Option<oneshot::Sender<()>>,
    served: tokio::task::JoinHandle<()>,
}

/// Where a provider replica registers: its service, replica name, version and rules.
struct Registering<'a> {
    fixture: &'a Fixture,
    service: &'a str,
    version: &'a str,
    rules: &'a ServiceRules,
}

impl ProviderReplica {
    /// Registers replica `label` as an SDK app does at startup, builds its gateway verifier
    /// from the registration, and serves `declared` with it. `label` is recorded in `calls`
    /// on every callback. `auth` replicas set `x-user-id` and a cookie; other replicas
    /// record the `x-user-id` they see and mark the response.
    async fn start(
        declared: &NamedMiddleware,
        label: &'static str,
        calls: &Calls,
        at: Registering<'_>,
    ) -> Result<(Self, ReplicaStatus), Box<dyn Error>> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (admin, registration) = at
            .fixture
            .registration(
                at.service,
                label,
                at.version,
                at.rules,
                format!("http://{addr}/"),
            )
            .await?;
        let verifier = HelloVerifier::new(&admin, &registration)?;
        let calls = Arc::clone(calls);
        let auth = label.starts_with("auth");
        let layer = middleware::from_fn(move |mut request: Request, next: Next| {
            let calls = Arc::clone(&calls);
            async move {
                let seen = request
                    .headers()
                    .get("x-user-id")
                    .map(|value| value.to_str().unwrap_or_default().to_owned());
                calls
                    .lock()
                    .unwrap()
                    .push(format!("{label} saw {}", seen.as_deref().unwrap_or("-")));
                if auth {
                    request
                        .headers_mut()
                        .insert("x-user-id", HeaderValue::from_static("u-42"));
                }
                let mut response: Response = next.run(request).await;
                let header = if auth {
                    (SET_COOKIE, HeaderValue::from_static("session=renewed"))
                } else {
                    (
                        "x-audited".parse().unwrap(),
                        HeaderValue::from_static("yes"),
                    )
                };
                response.headers_mut().append(header.0, header.1);
                response
            }
        });
        let app = Router::new()
            .route("/login", axum::routing::get(|| async { "login" }))
            .nest(
                &declared.path,
                callback(&verifier, ServiceBuilder::new().layer(layer)),
            );
        let listener = vanguard_sdk::VanguardListener::from_tokio(listener, verifier)?;
        let (stop, stopped) = oneshot::channel::<()>();
        let served = tokio::spawn(async move {
            vanguard_sdk::serve_with_shutdown(listener, app, async {
                let _ = stopped.await;
            })
            .await;
        });
        Ok((
            Self {
                addr,
                stop: Some(stop),
                served,
            },
            registration.status,
        ))
    }

    fn url(&self) -> String {
        format!("http://{}/", self.addr)
    }

    /// Stops accepting and closes idle connections, like an instance that shut down.
    async fn shut_down(mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        let _ = (&mut self.served).await;
    }
}

struct Fixture {
    admin_addr: SocketAddr,
    id: String,
}

impl Fixture {
    fn name(&self, prefix: &str) -> String {
        format!("{prefix}-{}", self.id)
    }

    fn host(&self, prefix: &str) -> String {
        format!("{}.test", self.name(prefix))
    }

    fn client(&self, replica: &str) -> Result<AdminClient, Box<dyn Error>> {
        Ok(AdminClient::new(
            &format!("http://{}", self.admin_addr),
            &format!("e2e-{}-{replica}", self.id),
        )?)
    }

    /// A route for `prefix` on `host` to group `g`. Its priority puts it ahead of
    /// host-independent routes other tests left in the shared database.
    fn route(&self, host: String, prefix: &str) -> RouteDefinition {
        RouteDefinition {
            name: "api".into(),
            host: Some(host),
            path_prefix: Some(prefix.into()),
            priority: 100,
            replica_groups: group(),
            ..RouteDefinition::default()
        }
    }

    async fn register(
        &self,
        service: &str,
        replica: &str,
        version: &str,
        rules: &ServiceRules,
        url: String,
    ) -> Result<ReplicaStatus, Box<dyn Error>> {
        let (_, registration) = self
            .registration(service, replica, version, rules, url)
            .await?;
        Ok(registration.status)
    }

    /// Registers `replica` and returns its client with the registration.
    async fn registration(
        &self,
        service: &str,
        replica: &str,
        version: &str,
        rules: &ServiceRules,
        url: String,
    ) -> Result<(AdminClient, Registration), Box<dyn Error>> {
        let client = self.client(replica)?;
        let registration = client
            .register(
                service,
                version,
                rules,
                &ReplicaDefinition {
                    destination: ReplicaDestination::url(url),
                    weight: 1,
                    groups: vec!["g".into()],
                    readiness_path: None,
                },
            )
            .await?;
        Ok((client, registration))
    }
}

/// A reply's status code, headers (lowercase names) and body.
struct Reply {
    status: u16,
    headers: Vec<(String, String)>,
    body: String,
}

impl Reply {
    fn all(&self, name: &str) -> Vec<&str> {
        self.headers
            .iter()
            .filter(|(header, _)| header == name)
            .map(|(_, value)| value.as_str())
            .collect()
    }

    /// The upstream's echo of the headers it received.
    fn upstream_header(&self, name: &str) -> Option<String> {
        let start = self.body.find('{')?;
        let end = self.body.rfind('}')?;
        let echo: serde_json::Value = serde_json::from_str(&self.body[start..=end]).ok()?;
        echo["headers"][name].as_str().map(str::to_owned)
    }
}

async fn fetch(proxy: SocketAddr, host: &str, path: &str, headers: &str) -> Reply {
    let request =
        format!("GET {path} HTTP/1.1\r\nHost: {host}\r\n{headers}Connection: close\r\n\r\n");
    let reply = exchange_raw(proxy, &request).await.unwrap_or_default();
    let (head, body) = reply.split_once("\r\n\r\n").unwrap_or((&reply, ""));
    let mut lines = head.lines();
    let status = lines
        .next()
        .and_then(|line| line.split(' ').nth(1))
        .and_then(|code| code.parse().ok())
        .unwrap_or(0);
    let headers = lines
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name.trim().to_ascii_lowercase(), value.trim().to_owned()))
        .collect();
    Reply {
        status,
        headers,
        body: body.to_owned(),
    }
}

/// Waits until `check` holds for 20 requests in a row.
async fn converged(
    proxy: SocketAddr,
    host: &str,
    what: &str,
    check: impl Fn(&Reply) -> bool,
) -> TestResult {
    let last = std::cell::RefCell::new(String::new());
    timeout(Duration::from_secs(10), async {
        loop {
            let mut agreeing = 0;
            while agreeing < 20 {
                let reply = fetch(proxy, host, "/app", "").await;
                if !check(&reply) {
                    *last.borrow_mut() = format!("{} {}", reply.status, reply.body);
                    break;
                }
                agreeing += 1;
            }
            if agreeing == 20 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .map_err(|_| {
        format!(
            "the gateway never converged: {what}; last reply {}",
            last.borrow()
        )
    })?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn a_chain_of_two_sdk_providers_through_the_real_listener() -> TestResult {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            let admin_listener = TcpListener::bind("127.0.0.1:0").await?;
            let admin_addr = admin_listener.local_addr()?;
            let admin_stop = CancellationToken::new();
            let admin_task =
                tokio::task::spawn_local(vanguard_admin::serve(admin_listener, admin_stop.clone()));
            let fixture = Fixture {
                admin_addr,
                id: ulid::Ulid::generate().to_string().to_lowercase(),
            };
            let (identity, audit_service, orders) = (
                fixture.name("identity"),
                fixture.name("audit"),
                fixture.name("orders"),
            );
            let (auth, audit) = (fixture.name("auth"), fixture.name("audit-mw"));

            // Provider `identity` provides `auth` from two replicas; `audit` forwards the
            // identity `auth` sets.
            let calls: Calls = Arc::default();
            let auth_declared = NamedMiddleware {
                timeout_ms: Some(2_000),
                ..NamedMiddleware::new(&auth, group())
            };
            let audit_declared = NamedMiddleware {
                forward_headers: vec!["x-user-id".into()],
                timeout_ms: Some(2_000),
                ..NamedMiddleware::new(&audit, group())
            };
            let identity_rules = |declared: &NamedMiddleware| ServiceRules {
                routes: vec![fixture.route(fixture.host("identity"), "/")],
                provided_middleware: vec![declared.clone()],
                ..ServiceRules::default()
            };
            let identity_v1 = identity_rules(&auth_declared);
            let at_identity = || Registering {
                fixture: &fixture,
                service: &identity,
                version: "1.0.0",
                rules: &identity_v1,
            };
            let (auth_a, status) =
                ProviderReplica::start(&auth_declared, "auth-a", &calls, at_identity()).await?;
            assert_eq!(status, ReplicaStatus::Current);
            let (auth_b, status) =
                ProviderReplica::start(&auth_declared, "auth-b", &calls, at_identity()).await?;
            assert_eq!(status, ReplicaStatus::Current);
            let audit_rules = ServiceRules {
                provided_middleware: vec![audit_declared.clone()],
                ..ServiceRules::default()
            };
            let (audit_replica, status) = ProviderReplica::start(
                &audit_declared,
                "audit",
                &calls,
                Registering {
                    fixture: &fixture,
                    service: &audit_service,
                    version: "1.0.0",
                    rules: &audit_rules,
                },
            )
            .await?;
            assert_eq!(status, ReplicaStatus::Current);
            let orders_rules = ServiceRules {
                routes: vec![fixture.route(fixture.host("orders"), "/app")],
                middleware: vec![auth.clone(), audit.clone()],
                ..ServiceRules::default()
            };
            let status = fixture
                .register(
                    &orders,
                    "orders",
                    "1.0.0",
                    &orders_rules,
                    format!("http://{}/", upstream.addr),
                )
                .await?;
            assert_eq!(status, ReplicaStatus::Current);

            let config = ProxyConfig {
                proxy_addr: ([127, 0, 0, 1], 0).into(),
                admin_addr: None,
                ..ProxyConfig::default()
            };
            let (snapshot, reload) = Reload::start(&DatabaseConfig::for_proxy()?).await?;
            let gateway = Gateway::bind(&config).await?;
            let proxy = gateway.proxy_addr()?;
            let (stop, stopped) = oneshot::channel::<()>();
            let serving = gateway.serve(snapshot, Default::default(), Some(reload), async {
                let _ = stopped.await;
                Ok(())
            });
            let orders_host = fixture.host("orders");
            let checks = async {
                // Chain order and header visibility: `audit` sees the identity `auth`
                // set, never the client's, and so does the upstream.
                converged(proxy, &orders_host, "the chain is served", |reply| {
                    reply.status == 200
                })
                .await?;
                calls.lock().unwrap().clear();
                let reply = fetch(proxy, &orders_host, "/app", "X-User-Id: mallory\r\n").await;
                assert_eq!(reply.status, 200, "{}", reply.body);
                assert_eq!(reply.upstream_header("x-user-id").as_deref(), Some("u-42"));
                assert_eq!(reply.all("set-cookie"), ["session=renewed"]);
                assert_eq!(reply.all("x-audited"), ["yes"]);
                let seen = calls.lock().unwrap().clone();
                assert_eq!(seen.len(), 2, "{seen:?}");
                assert!(
                    seen[0].starts_with("auth-") && seen[0].ends_with("saw -"),
                    "{seen:?}"
                );
                assert_eq!(seen[1], "audit saw u-42");

                // Both auth replicas share the callbacks; when one stops, the other takes
                // every callback and no request fails.
                calls.lock().unwrap().clear();
                for _ in 0..10 {
                    assert_eq!(fetch(proxy, &orders_host, "/app", "").await.status, 200);
                }
                let served_by = |label: &str| {
                    calls
                        .lock()
                        .unwrap()
                        .iter()
                        .filter(|call| call.starts_with(label))
                        .count()
                };
                assert!(served_by("auth-a") > 0 && served_by("auth-b") > 0);
                auth_a.shut_down().await;
                tokio::time::sleep(Duration::from_millis(50)).await;
                calls.lock().unwrap().clear();
                for _ in 0..10 {
                    let reply = fetch(proxy, &orders_host, "/app", "").await;
                    assert_eq!(reply.status, 200, "{}", reply.body);
                }
                assert_eq!(served_by("auth-a"), 0);
                assert_eq!(served_by("auth-b"), 10);

                // The provider's callback path is not reachable through its own route.
                calls.lock().unwrap().clear();
                let probe = fetch(
                    proxy,
                    &fixture.host("identity"),
                    &format!("/_vanguard/middleware/{auth}"),
                    "",
                )
                .await;
                assert_eq!(probe.status, 404, "{}", probe.body);
                let encoded = fetch(
                    proxy,
                    &fixture.host("identity"),
                    &format!("/x/..%2F%5Fvanguard/middleware/{auth}"),
                    "",
                )
                .await;
                assert_eq!(encoded.status, 404, "{}", encoded.body);
                assert!(calls.lock().unwrap().is_empty());
                let login = fetch(proxy, &fixture.host("identity"), "/login", "").await;
                assert_eq!(login.status, 200, "{}", login.body);

                // A new provider version takes the name with it: callbacks follow its
                // current replicas.
                let identity_v2 = identity_rules(&auth_declared);
                let (auth_c, status) = ProviderReplica::start(
                    &auth_declared,
                    "auth-c",
                    &calls,
                    Registering {
                        fixture: &fixture,
                        service: &identity,
                        version: "2.0.0",
                        rules: &identity_v2,
                    },
                )
                .await?;
                assert_eq!(status, ReplicaStatus::Current);
                converged(proxy, &orders_host, "callbacks go to 2.0.0", |reply| {
                    reply.status == 200
                        && calls
                            .lock()
                            .unwrap()
                            .drain(..)
                            .all(|call| !call.starts_with("auth-b"))
                })
                .await?;
                calls.lock().unwrap().clear();
                for _ in 0..5 {
                    assert_eq!(fetch(proxy, &orders_host, "/app", "").await.status, 200);
                }
                assert_eq!(served_by("auth-c"), 5);
                assert_eq!(served_by("auth-b"), 0);

                // The provider drops the name in 3.0.0: the consumer's chain is unregistered.
                let without = ServiceRules {
                    routes: vec![fixture.route(fixture.host("identity"), "/")],
                    ..ServiceRules::default()
                };
                let status = fixture
                    .register(&identity, "auth-c", "3.0.0", &without, auth_c.url())
                    .await?;
                assert_eq!(status, ReplicaStatus::Current);
                converged(proxy, &orders_host, "auth is unregistered", |reply| {
                    reply.status == 503
                        && reply
                            .body
                            .contains(&format!("The middleware {auth} is not registered"))
                })
                .await?;
                auth_b.shut_down().await;
                auth_c.shut_down().await;
                audit_replica.shut_down().await;
                let _ = stop.send(());
                Ok::<_, Box<dyn Error>>(())
            };
            let (served, checked) = tokio::join!(serving, checks);
            served?;
            checked?;

            let admin = fixture.client("orders")?;
            for service in [&orders, &audit_service, &identity] {
                admin.delete_service(service).await?;
            }
            admin_stop.cancel();
            admin_task.await??;
            Ok(())
        })
        .await
}
