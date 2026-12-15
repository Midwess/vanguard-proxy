//! The admin client against the real admin listener. Needs a migrated test database.

use serde_json::json;
use std::{env, error::Error};
use tokio::{net::TcpListener, task::LocalSet};
use tokio_util::sync::CancellationToken;
use vanguard_sdk::{
    AdminClient, Listener, MiddlewareDefinition, PluginDefinition, ReplicaDefinition,
    ReplicaDestination, ReplicaGroupDefinition, RouteDefinition, ServiceDefinition, SigningSecret,
    admin::Error as AdminError,
};

type TestResult = Result<(), Box<dyn Error>>;

async fn with_admin(test: impl AsyncFnOnce(AdminClient) -> TestResult) -> TestResult {
    env::var("DATABASE_URL")?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let client = AdminClient::new(&format!("http://{}", listener.local_addr()?))?;
    let stop = CancellationToken::new();
    LocalSet::new()
        .run_until(async {
            let serving = tokio::task::spawn_local(vanguard_admin::serve(listener, stop.clone()));
            let result = test(client).await;
            stop.cancel();
            serving.await??;
            result
        })
        .await
}

fn unique(prefix: &str) -> String {
    format!(
        "{prefix}-{}",
        ulid::Ulid::generate().to_string().to_lowercase()
    )
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn registers_a_service_end_to_end_without_admin_requests() -> TestResult {
    with_admin(async |admin| {
        let name = unique("orders");
        let definition = ServiceDefinition {
            routes: vec![RouteDefinition {
                name: "checkout".into(),
                path_prefix: Some("/checkout".into()),
                listeners: vec![Listener::ProxyTls],
                replica_groups: Some(vec![ReplicaGroupDefinition {
                    name: "primary".into(),
                    priority: 10,
                }]),
                ..RouteDefinition::default()
            }],
            retries: Some(2),
            ..ServiceDefinition::default()
        };
        let service = admin.put_service(&name, &definition).await?;
        assert_eq!(service.name, name);
        let group = service
            .group_id("checkout", "primary")
            .expect("the group was created")
            .to_owned();

        // Repeating the registration keeps the same group.
        let again = admin.put_service(&name, &definition).await?;
        assert_eq!(again.group_id("checkout", "primary"), Some(group.as_str()));

        let replica = ulid::Ulid::generate().to_string();
        let registered = admin
            .put_replica(
                &name,
                &replica,
                &ReplicaDefinition {
                    destination: ReplicaDestination::url("https://replica.internal:8443/"),
                    weight: 3,
                    group_ids: vec![group.clone()],
                },
            )
            .await?;
        assert_eq!(registered["url"], "https://replica.internal:8443/");

        let plugin = admin
            .add_plugin(
                &name,
                Some("checkout"),
                &PluginDefinition::new("correlation-id", json!({"echo_downstream": true})),
            )
            .await?;
        assert_eq!(plugin["name"], "correlation-id");

        let middleware = MiddlewareDefinition {
            callback_url: "http://auth.internal:9000/vanguard".into(),
            timeout_ms: 500,
            forward_headers: vec!["authorization".into()],
            signing_secret: None,
        };
        let created = admin.put_middleware(&name, &middleware).await?;
        let secret = created.signing_secret.expect("generated once");
        assert_eq!(secret.bytes().map(|bytes| bytes.len()), Some(32));
        assert!(
            admin
                .put_middleware(&name, &middleware)
                .await?
                .signing_secret
                .is_none()
        );
        let rotated = admin.rotate_middleware_secret(&name).await?;
        assert_ne!(rotated, secret);
        let shared = MiddlewareDefinition {
            signing_secret: Some(SigningSecret::from_hex("cd".repeat(32))),
            ..middleware
        };
        assert!(
            admin
                .put_middleware(&name, &shared)
                .await?
                .signing_secret
                .is_none()
        );

        assert!(admin.get_service(&name).await?.is_some());
        admin.delete_service(&name).await?;
        assert!(admin.get_service(&name).await?.is_none());
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn admin_rejections_carry_the_admin_message() -> TestResult {
    with_admin(async |admin| {
        let error = admin
            .put_service(
                &unique("bad"),
                &ServiceDefinition {
                    routes: vec![RouteDefinition {
                        name: "not a valid name".into(),
                        ..RouteDefinition::default()
                    }],
                    ..ServiceDefinition::default()
                },
            )
            .await
            .unwrap_err();
        match error {
            AdminError::Rejected { status, message } => {
                assert_eq!(status, 400);
                assert!(!message.is_empty());
            }
            other => panic!("unexpected error: {other}"),
        }
        Ok(())
    })
    .await
}
