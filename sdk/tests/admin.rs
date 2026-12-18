//! The admin client against the real admin listener. Needs a migrated test database.

use serde_json::json;
use std::{
    env,
    error::Error,
    sync::{Mutex, Once},
};
use tokio::{net::TcpListener, task::LocalSet};
use tokio_util::sync::CancellationToken;
use vanguard_sdk::{
    AdminClient, Listener, NamedMiddleware, PluginDefinition, ReplicaDefinition,
    ReplicaDestination, ReplicaGroupDefinition, ReplicaStatus, RouteDefinition, ServiceRules,
    admin::Error as AdminError,
};

type TestResult = Result<(), Box<dyn Error>>;

/// Serves the admin API and passes its URL to `test`.
async fn with_admin_url(test: impl AsyncFnOnce(&str) -> TestResult) -> TestResult {
    env::var("DATABASE_URL")?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let stop = CancellationToken::new();
    LocalSet::new()
        .run_until(async {
            let serving = tokio::task::spawn_local(vanguard_admin::serve(listener, stop.clone()));
            let result = test(&url).await;
            stop.cancel();
            serving.await??;
            result
        })
        .await
}

/// Like [`with_admin_url`], with a client for a fresh app instance.
async fn with_admin(test: impl AsyncFnOnce(AdminClient) -> TestResult) -> TestResult {
    with_admin_url(async |url| test(AdminClient::new(url, &unique("web"))?).await).await
}

fn unique(prefix: &str) -> String {
    format!(
        "{prefix}-{}",
        ulid::Ulid::generate().to_string().to_lowercase()
    )
}

/// Records every `vanguard_sdk` log record, for tests that check what was logged.
struct Recorder(Mutex<Vec<(log::Level, String)>>);

impl log::Log for Recorder {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        metadata.target().starts_with("vanguard_sdk")
    }

    fn log(&self, record: &log::Record<'_>) {
        if self.enabled(record.metadata()) {
            self.0
                .lock()
                .unwrap()
                .push((record.level(), record.args().to_string()));
        }
    }

    fn flush(&self) {}
}

static RECORDER: Recorder = Recorder(Mutex::new(Vec::new()));

/// The records that mention `service`; tests run in parallel, each with its own service.
fn logged(service: &str) -> Vec<(log::Level, String)> {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        log::set_logger(&RECORDER).expect("one logger");
        log::set_max_level(log::LevelFilter::Info);
    });
    RECORDER
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, message)| message.contains(service))
        .cloned()
        .collect()
}

fn route(name: &str, listeners: Vec<Listener>) -> RouteDefinition {
    RouteDefinition {
        name: name.into(),
        path_prefix: Some(format!("/{name}")),
        listeners,
        replica_groups: vec![ReplicaGroupDefinition {
            name: "primary".into(),
            priority: 10,
        }],
        ..RouteDefinition::default()
    }
}

fn replica(url: &str) -> ReplicaDefinition {
    ReplicaDefinition {
        destination: ReplicaDestination::url(url),
        weight: 1,
        groups: vec!["primary".into()],
        readiness_path: None,
    }
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn registers_a_versioned_service_end_to_end() -> TestResult {
    with_admin_url(async |url| {
        logged("");
        let name = unique("orders");
        let rules = ServiceRules {
            routes: vec![
                route("internal", Vec::new()),
                route("public", vec![Listener::Proxy, Listener::ProxyTls]),
            ],
            plugins: vec![PluginDefinition::new(
                "correlation-id",
                json!({"echo_downstream": true}),
            )],
            retries: Some(2),
            ..ServiceRules::default()
        };
        let first = AdminClient::new(url, &unique("web"))?;
        let registration = first
            .register(
                &name,
                "1.4.0+build.7",
                &rules,
                &replica("https://replica.internal:8443/"),
            )
            .await?;
        assert_eq!(registration.status, ReplicaStatus::Current);
        assert_eq!(registration.version, "1.4.0");
        assert_eq!(registration.current_version.as_deref(), Some("1.4.0"));
        assert_eq!(registration.reason, None);

        let service = first.get_service(&name).await?.expect("registered");
        assert_eq!(service.current_version.as_deref(), Some("1.4.0"));
        let listeners = |route: &str| {
            service
                .routes
                .iter()
                .find(|candidate| candidate.name == route)
                .map(|route| route.listeners.clone())
        };
        // A route without listeners is internal only.
        assert_eq!(listeners("internal"), Some(vec![Listener::Proxy]));
        assert_eq!(
            listeners("public"),
            Some(vec![Listener::Proxy, Listener::ProxyTls])
        );
        assert_eq!(service.routes[0].replica_groups[0].name, "primary");

        // A newer version makes this replica outdated: a warning, not an error.
        let newer = ServiceRules {
            retries: Some(1),
            ..rules.clone()
        };
        let second = AdminClient::new(url, &unique("web"))?;
        second
            .register(
                &name,
                "1.5.0",
                &newer,
                &replica("http://replica.internal:8080/"),
            )
            .await?;
        let registration = first
            .register(
                &name,
                "1.4.0",
                &rules,
                &replica("https://replica.internal:8443/"),
            )
            .await?;
        assert_eq!(registration.status, ReplicaStatus::Outdated);
        assert_eq!(registration.current_version.as_deref(), Some("1.5.0"));

        // Other rules under a stored version: an error that says to raise the version.
        let changed = ServiceRules {
            retries: Some(3),
            ..rules.clone()
        };
        let registration = second
            .register(
                &name,
                "1.5.0",
                &changed,
                &replica("http://replica.internal:8080/"),
            )
            .await?;
        assert_eq!(registration.status, ReplicaStatus::Conflict);
        assert!(registration.reason.is_some());

        let logged = logged(&name);
        let levels: Vec<_> = logged.iter().map(|(level, _)| *level).collect();
        assert_eq!(
            levels,
            [
                log::Level::Info,
                log::Level::Info,
                log::Level::Warn,
                log::Level::Error
            ],
            "{logged:?}"
        );
        assert!(
            logged[2].1.contains("version 1.5.0 is current"),
            "{logged:?}"
        );
        assert!(
            logged[3]
                .1
                .contains("Raise the service version whenever the rules change"),
            "{logged:?}"
        );

        first.delete_service(&name).await?;
        assert!(first.get_service(&name).await?.is_none());
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn providers_register_named_middleware_and_consumers_their_chains() -> TestResult {
    with_admin(async |admin| {
        let (identity, orders, billing) = (unique("identity"), unique("orders"), unique("billing"));
        let auth = unique("auth");
        let provided = NamedMiddleware {
            timeout_ms: Some(500),
            forward_headers: vec!["authorization".into(), "cookie".into()],
            ..NamedMiddleware::new(
                &auth,
                vec![ReplicaGroupDefinition {
                    name: "primary".into(),
                    priority: 10,
                }],
            )
        };
        let provider = ServiceRules {
            provided_middleware: vec![provided],
            ..ServiceRules::default()
        };
        let registration = admin
            .register(
                &identity,
                "1.0.0",
                &provider,
                &replica("http://identity.internal:8080/"),
            )
            .await?;
        assert_eq!(registration.status, ReplicaStatus::Current);

        let consumer = ServiceRules {
            middleware: vec![auth.clone()],
            routes: vec![
                route("orders", Vec::new()),
                RouteDefinition {
                    middleware: Some(Vec::new()),
                    ..route("health", Vec::new())
                },
            ],
            ..ServiceRules::default()
        };
        let registration = admin
            .register(
                &orders,
                "1.0.0",
                &consumer,
                &replica("http://orders.internal:8080/"),
            )
            .await?;
        assert_eq!(registration.status, ReplicaStatus::Current);

        // The name is taken: another service's version providing it is rejected whole.
        let claimed = admin
            .register(
                &billing,
                "1.0.0",
                &provider,
                &replica("http://billing.internal:8080/"),
            )
            .await?;
        assert_eq!(claimed.status, ReplicaStatus::Conflict);
        assert_eq!(claimed.current_version, None);
        let reason = claimed.reason.expect("a reason");
        assert!(reason.contains(&identity), "{reason}");
        assert!(
            logged(&billing)
                .iter()
                .any(|(level, message)| *level == log::Level::Error && message.contains(&auth)),
            "{:?}",
            logged(&billing)
        );

        for service in [&billing, &orders, &identity] {
            admin.delete_service(service).await?;
        }
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn admin_rejections_carry_the_admin_message() -> TestResult {
    with_admin(async |admin| {
        let rules = ServiceRules {
            plugins: vec![PluginDefinition::new(
                "request-size-limiting",
                json!({"allowed_payload_size": -1}),
            )],
            ..ServiceRules::default()
        };
        let error = admin
            .register(
                &unique("bad"),
                "1.0.0",
                &rules,
                &ReplicaDefinition {
                    groups: Vec::new(),
                    ..replica("http://replica.internal:8080/")
                },
            )
            .await
            .unwrap_err();
        match error {
            AdminError::Rejected { status, message } => {
                assert_eq!(status, 400);
                assert!(message.contains("request-size-limiting"), "{message}");
            }
            other => panic!("unexpected error: {other}"),
        }
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn admin_accepts_the_sdk_boundary_replica_ids() -> TestResult {
    with_admin_url(async |url| {
        let service = unique("orders");
        let admin = AdminClient::new(url, &unique("web"))?;
        let rules = ServiceRules {
            routes: vec![route("orders", Vec::new())],
            ..ServiceRules::default()
        };
        let base = unique("pod");
        let longest = format!("{base}:{}", "a".repeat(127 - base.len()));
        assert_eq!(longest.len(), 128);
        for id in [longest.as_str(), "web-7f9c4:0", "..."] {
            let instance = AdminClient::new(url, id)?;
            let registration = instance
                .register(
                    &service,
                    "1.0.0",
                    &rules,
                    &replica("http://orders.internal:8080/"),
                )
                .await?;
            assert_eq!(registration.status, ReplicaStatus::Current);
            instance.delete_replica(&service).await?;
        }
        admin.delete_service(&service).await?;
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn deregister_removes_the_instance_from_every_service() -> TestResult {
    with_admin(async |admin| {
        let services = [unique("orders"), unique("billing")];
        let rules = ServiceRules {
            routes: vec![route("app", Vec::new())],
            ..ServiceRules::default()
        };
        for service in &services {
            admin
                .register(
                    service,
                    "1.0.0",
                    &rules,
                    &replica("http://app.internal:8080/"),
                )
                .await?;
        }

        assert!(admin.deregister().await?);
        assert!(!admin.deregister().await?);
        for service in &services {
            // The services stay; only the instance's replicas went.
            assert!(admin.get_service(service).await?.is_some());
            admin.delete_service(service).await?;
        }
        Ok(())
    })
    .await
}
