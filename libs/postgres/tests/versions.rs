//! Service versions in PostgreSQL: the `0.0.0` backfill of legacy rows, deleting a
//! service that has versions, and memberships rebuilt by group name.

use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, PaginatorTrait, QueryFilter,
    Set, TransactionTrait,
};
use serde_json::json;
use std::{collections::BTreeMap, env, error::Error, num::NonZeroU16};
use vanguard_config::DatabaseConfig;
use vanguard_postgres::{
    connect,
    migrations::backfill_legacy_versions,
    models::{
        plugins, replica_group_memberships, replica_groups, replicas, routes, service_versions,
        services,
    },
    new_id,
    replicas::{ReplicaAddress, ReplicaRegistration, rebuild_memberships, register},
    service_rules::{PluginRule, ReplicaGroupRule, RouteRule, ServiceRules},
};

type TestResult = Result<(), Box<dyn Error>>;

/// A placeholder the backfill overwrites: replica versions are `NOT NULL` once migrated.
const PLACEHOLDER_HASH: &str = "0000000000000000000000000000000000000000000000000000000000000000";

async fn begin() -> Result<DatabaseTransaction, Box<dyn Error>> {
    env::var("DATABASE_URL")?;
    let db = connect(&DatabaseConfig::from_env()?).await?;
    Ok(db.begin().await?)
}

async fn service(tx: &impl ConnectionTrait, retries: i16) -> Result<String, Box<dyn Error>> {
    let id = new_id();
    services::Entity::insert(services::ActiveModel {
        id: Set(id.clone()),
        name: Set(format!("svc-{}", id.to_lowercase())),
        retries: Set(retries),
        ..Default::default()
    })
    .exec(tx)
    .await?;
    Ok(id)
}

async fn route(
    tx: &impl ConnectionTrait,
    service_id: &str,
    name: &str,
    listeners: &[&str],
) -> Result<String, Box<dyn Error>> {
    let id = new_id();
    routes::Entity::insert(routes::ActiveModel {
        id: Set(id.clone()),
        service_id: Set(service_id.to_owned()),
        name: Set(name.to_owned()),
        priority: Set(3),
        path_prefix: Set(Some(format!("/{name}"))),
        methods: Set(vec!["POST".into(), "GET".into()]),
        headers: Set(json!({"x-tenant": ["b", "a"]})),
        listeners: Set(listeners.iter().map(|&name| name.to_owned()).collect()),
        ..Default::default()
    })
    .exec(tx)
    .await?;
    Ok(id)
}

async fn group(
    tx: &impl ConnectionTrait,
    service_id: &str,
    route_id: &str,
    name: &str,
    priority: i32,
) -> Result<String, Box<dyn Error>> {
    let id = new_id();
    replica_groups::Entity::insert(replica_groups::ActiveModel {
        id: Set(id.clone()),
        service_id: Set(service_id.to_owned()),
        route_id: Set(route_id.to_owned()),
        name: Set(name.to_owned()),
        priority: Set(priority),
    })
    .exec(tx)
    .await?;
    Ok(id)
}

async fn plugin(
    tx: &impl ConnectionTrait,
    service_id: &str,
    route_id: Option<&str>,
    name: &str,
    enabled: bool,
) -> Result<(), Box<dyn Error>> {
    plugins::Entity::insert(plugins::ActiveModel {
        id: Set(new_id()),
        service_id: Set(service_id.to_owned()),
        route_id: Set(route_id.map(str::to_owned)),
        name: Set(name.to_owned()),
        config: Set(json!({"echo_downstream": true})),
        enabled: Set(enabled),
    })
    .exec(tx)
    .await?;
    Ok(())
}

async fn replica(
    tx: &impl ConnectionTrait,
    service_id: &str,
    id: &str,
    groups: &[String],
) -> Result<(), Box<dyn Error>> {
    register(
        tx,
        service_id,
        ReplicaRegistration {
            readiness_path: None,
            id,
            address: ReplicaAddress::from_registration(
                "192.0.2.10".parse()?,
                None,
                None,
                NonZeroU16::new(8080),
                None,
            )?,
            weight: 1,
            groups,
            version: "9.9.9",
            rules_hash: PLACEHOLDER_HASH,
        },
    )
    .await?;
    Ok(())
}

async fn member(
    tx: &impl ConnectionTrait,
    service_id: &str,
    replica: &str,
    group: &str,
) -> Result<(), Box<dyn Error>> {
    replica_group_memberships::Entity::insert(replica_group_memberships::ActiveModel {
        service_id: Set(service_id.to_owned()),
        replica_id: Set(replica.to_owned()),
        replica_group_id: Set(group.to_owned()),
    })
    .exec(tx)
    .await?;
    Ok(())
}

async fn memberships(tx: &impl ConnectionTrait, service_id: &str) -> Result<u64, Box<dyn Error>> {
    Ok(replica_group_memberships::Entity::find()
        .filter(replica_group_memberships::Column::ServiceId.eq(service_id))
        .count(tx)
        .await?)
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn backfill_stores_legacy_rows_as_version_0_0_0() -> TestResult {
    let tx = begin().await?;
    let service_id = service(&tx, 2).await?;
    let every = route(&tx, &service_id, "every", &[]).await?;
    let internal = route(&tx, &service_id, "internal", &["proxy"]).await?;
    let primary = group(&tx, &service_id, &every, "primary", 10).await?;
    let backup = group(&tx, &service_id, &every, "backup", 0).await?;
    let internal_primary = group(&tx, &service_id, &internal, "primary", 0).await?;
    plugin(&tx, &service_id, None, "correlation-id", false).await?;
    plugin(&tx, &service_id, Some(&internal), "correlation-id", true).await?;
    // Legacy rows hold replica group IDs only through memberships.
    replica(&tx, &service_id, "web-a:0", &[]).await?;
    replica(&tx, &service_id, "web-b:0", &[]).await?;
    member(&tx, &service_id, "web-a:0", &primary).await?;
    member(&tx, &service_id, "web-a:0", &internal_primary).await?;
    member(&tx, &service_id, "web-a:0", &backup).await?;
    replica(&tx, &service_id, "web-c:0", &[]).await?;
    services::Entity::update_many()
        .col_expr(
            services::Column::CurrentVersion,
            sea_orm::sea_query::Expr::value(Option::<String>::None),
        )
        .filter(services::Column::Id.eq(&service_id))
        .exec(&tx)
        .await?;

    backfill_legacy_versions(&tx).await?;

    let stored = service_versions::Entity::find_by_id((service_id.clone(), "0.0.0".to_owned()))
        .one(&tx)
        .await?
        .expect("0.0.0 stored");
    let rules: ServiceRules = serde_json::from_value(stored.rules.clone())?;
    let legacy_route = |name: &str, listeners: Vec<String>, groups, plugins| RouteRule {
        name: name.into(),
        priority: 3,
        host: None,
        path_prefix: Some(format!("/{name}")),
        methods: vec!["GET".into(), "POST".into()],
        headers: BTreeMap::from([("x-tenant".into(), vec!["a".into(), "b".into()])]),
        caller_group_id: None,
        strip_path: false,
        strip_prefix: None,
        preserve_host: false,
        listeners,
        replica_groups: groups,
        plugins,
        middleware: None,
    };
    let correlation = |enabled| PluginRule {
        name: "correlation-id".into(),
        config: json!({"echo_downstream": true}),
        enabled,
    };
    let group_rule = |name: &str, priority| ReplicaGroupRule {
        name: name.into(),
        priority,
    };
    let expected = ServiceRules {
        retries: 2,
        connect_timeout_ms: 60_000,
        write_timeout_ms: 60_000,
        read_timeout_ms: 60_000,
        plugins: vec![correlation(false)],
        routes: vec![
            // `[]` stays `[]`: it still accepts every listener.
            legacy_route(
                "every",
                Vec::new(),
                vec![group_rule("backup", 0), group_rule("primary", 10)],
                Vec::new(),
            ),
            legacy_route(
                "internal",
                vec!["proxy".into()],
                vec![group_rule("primary", 0)],
                vec![correlation(true)],
            ),
        ],
        middleware: Vec::new(),
        provided_middleware: Vec::new(),
    };
    assert_eq!(rules, expected);
    assert_eq!(stored.rules_hash, expected.hash().as_str());
    assert!(!stored.withdrawn);

    let service = services::Entity::find_by_id(service_id.clone())
        .one(&tx)
        .await?
        .expect("service");
    assert_eq!(service.current_version.as_deref(), Some("0.0.0"));
    let rows = replicas::Entity::find()
        .filter(replicas::Column::ServiceId.eq(&service_id))
        .all(&tx)
        .await?;
    let groups: BTreeMap<_, _> = rows
        .iter()
        .map(|row| (row.id.as_str(), row.groups.clone()))
        .collect();
    assert_eq!(
        groups,
        BTreeMap::from([
            ("web-a:0", vec!["backup".to_owned(), "primary".to_owned()]),
            ("web-b:0", Vec::new()),
            ("web-c:0", Vec::new()),
        ])
    );
    for row in &rows {
        assert_eq!(row.version, "0.0.0");
        assert_eq!(row.rules_hash, stored.rules_hash);
        assert_eq!(row.status, "current");
    }
    // Memberships are kept as they were.
    assert_eq!(memberships(&tx, &service_id).await?, 3);

    // A second run finds nothing left to do.
    backfill_legacy_versions(&tx).await?;
    assert_eq!(
        service_versions::Entity::find()
            .filter(service_versions::Column::ServiceId.eq(&service_id))
            .count(&tx)
            .await?,
        1
    );
    tx.rollback().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn deleting_a_service_removes_its_versions() -> TestResult {
    let tx = begin().await?;
    let service_id = service(&tx, 5).await?;
    for version in ["1.0.0", "1.1.0"] {
        service_versions::Entity::insert(service_versions::ActiveModel {
            service_id: Set(service_id.clone()),
            version: Set(version.to_owned()),
            rules: Set(json!({"routes": []})),
            rules_hash: Set(PLACEHOLDER_HASH.to_owned()),
            withdrawn: Set(false),
        })
        .exec(&tx)
        .await?;
    }
    services::Entity::update_many()
        .col_expr(
            services::Column::CurrentVersion,
            sea_orm::sea_query::Expr::value("1.1.0"),
        )
        .filter(services::Column::Id.eq(&service_id))
        .exec(&tx)
        .await?;

    // A current version without stored rules is refused.
    let savepoint = tx.begin().await?;
    let missing = services::Entity::update_many()
        .col_expr(
            services::Column::CurrentVersion,
            sea_orm::sea_query::Expr::value("2.0.0"),
        )
        .filter(services::Column::Id.eq(&service_id))
        .exec(&savepoint)
        .await;
    assert!(missing.is_err());
    savepoint.rollback().await?;

    let deleted = services::Entity::delete_by_id(service_id.clone())
        .exec(&tx)
        .await?;
    assert_eq!(deleted.rows_affected, 1);
    assert_eq!(
        service_versions::Entity::find()
            .filter(service_versions::Column::ServiceId.eq(&service_id))
            .count(&tx)
            .await?,
        0
    );
    tx.rollback().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn rebuild_joins_every_route_group_with_a_listed_name() -> TestResult {
    let tx = begin().await?;
    let service_id = service(&tx, 5).await?;
    let checkout = route(&tx, &service_id, "checkout", &["proxy"]).await?;
    let refunds = route(&tx, &service_id, "refunds", &["proxy"]).await?;
    let checkout_default = group(&tx, &service_id, &checkout, "default", 0).await?;
    let refunds_default = group(&tx, &service_id, &refunds, "default", 0).await?;
    let canary = group(&tx, &service_id, &refunds, "canary", 1).await?;
    replica(&tx, &service_id, "web-a:0", &["default".to_owned()]).await?;
    replica(
        &tx,
        &service_id,
        "web-b:0",
        &["canary".to_owned(), "unknown".to_owned()],
    )
    .await?;
    // Another service's group of the same name is never joined.
    let other = service(&tx, 5).await?;
    let other_route = route(&tx, &other, "checkout", &["proxy"]).await?;
    group(&tx, &other, &other_route, "default", 0).await?;

    rebuild_memberships(&tx, &service_id, None).await?;
    let joined = |replica: &'static str| {
        let tx = &tx;
        let service_id = service_id.clone();
        async move {
            let mut groups: Vec<_> = replica_group_memberships::Entity::find()
                .filter(replica_group_memberships::Column::ServiceId.eq(service_id))
                .filter(replica_group_memberships::Column::ReplicaId.eq(replica))
                .all(tx)
                .await?
                .into_iter()
                .map(|row| row.replica_group_id)
                .collect();
            groups.sort();
            Ok::<_, sea_orm::DbErr>(groups)
        }
    };
    let mut both = vec![checkout_default.clone(), refunds_default.clone()];
    both.sort();
    assert_eq!(joined("web-a:0").await?, both);
    assert_eq!(joined("web-b:0").await?, vec![canary.clone()]);
    assert_eq!(memberships(&tx, &other).await?, 0);

    // One replica's rebuild leaves the others alone.
    replica(&tx, &service_id, "web-a:0", &["canary".to_owned()]).await?;
    rebuild_memberships(&tx, &service_id, Some("web-a:0")).await?;
    assert_eq!(joined("web-a:0").await?, vec![canary.clone()]);
    assert_eq!(joined("web-b:0").await?, vec![canary]);
    tx.rollback().await?;
    Ok(())
}
