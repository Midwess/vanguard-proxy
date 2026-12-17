//! Named middleware ownership read from PostgreSQL: only current versions own names.

use sea_orm::{ActiveModelTrait, ConnectionTrait, EntityTrait, Set, TransactionTrait};
use serde_json::json;
use std::{env, error::Error};
use vanguard_config::DatabaseConfig;
use vanguard_postgres::{
    connect,
    models::{service_versions, services},
    named_middleware::middleware_owners,
    new_id,
};

type TestResult = Result<(), Box<dyn Error>>;

/// A service whose stored versions provide the given names; `current` is made current.
async fn service(
    tx: &impl ConnectionTrait,
    versions: &[(&str, &[&str])],
    current: Option<&str>,
) -> Result<(String, String), Box<dyn Error>> {
    let id = new_id();
    let name = format!("svc-{}", id.to_lowercase());
    services::Entity::insert(services::ActiveModel {
        id: Set(id.clone()),
        name: Set(name.clone()),
        ..Default::default()
    })
    .exec(tx)
    .await?;
    for (version, provided) in versions {
        let provided: Vec<_> = provided
            .iter()
            .map(|name| {
                json!({"name": name, "path": format!("/_vanguard/middleware/{name}"),
                    "timeout_ms": 1000, "forward_headers": [],
                    "replica_groups": [{"name": "default", "priority": 0}]})
            })
            .collect();
        service_versions::Entity::insert(service_versions::ActiveModel {
            service_id: Set(id.clone()),
            version: Set((*version).to_owned()),
            rules: Set(json!({"retries": 5, "connect_timeout_ms": 60000,
                "write_timeout_ms": 60000, "read_timeout_ms": 60000, "plugins": [],
                "routes": [], "provided_middleware": provided})),
            rules_hash: Set("0".repeat(64)),
            withdrawn: Set(false),
        })
        .exec_without_returning(tx)
        .await?;
    }
    if let Some(current) = current {
        services::ActiveModel {
            id: Set(id.clone()),
            current_version: Set(Some(current.to_owned())),
            ..Default::default()
        }
        .update(tx)
        .await?;
    }
    Ok((id, name))
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn only_another_services_current_version_owns_a_name() -> TestResult {
    env::var("DATABASE_URL")?;
    let db = connect(&DatabaseConfig::from_env()?).await?;
    let tx = db.begin().await?;
    let unique = |prefix: &str| format!("{prefix}-{}", new_id().to_lowercase());
    let (auth, audit, free) = (unique("auth"), unique("audit"), unique("free"));
    let (identity, identity_name) =
        service(&tx, &[("1.0.0", &[&auth, &audit])], Some("1.0.0")).await?;
    // Provides `free` only in an older, non-current version.
    let (_, _) = service(&tx, &[("1.0.0", &[&free]), ("2.0.0", &[])], Some("2.0.0")).await?;
    // A service with stored versions but no current one owns nothing.
    let (_, _) = service(&tx, &[("1.0.0", &[&free])], None).await?;

    let names = [auth.as_str(), audit.as_str(), free.as_str()];
    let other = new_id();
    assert_eq!(
        middleware_owners(&tx, &names, &other).await?,
        [
            (audit.clone(), identity_name.clone()),
            (auth.clone(), identity_name.clone())
        ]
    );
    // A service's own names are not counted against it.
    assert!(middleware_owners(&tx, &names, &identity).await?.is_empty());
    assert!(
        middleware_owners(&tx, &[free.as_str()], &other)
            .await?
            .is_empty()
    );
    assert!(middleware_owners(&tx, &[], &other).await?.is_empty());
    tx.rollback().await?;
    Ok(())
}
