use sea_orm::{
    ColumnTrait, DatabaseTransaction, DbErr, EntityTrait, PaginatorTrait, QueryFilter, Set,
    TransactionTrait,
};
use serde_json::json;
use std::{env, error::Error};
use vanguard_config::DatabaseConfig;
use vanguard_postgres::{
    connect,
    models::{plugins, routes, services},
    new_id,
};

async fn service(tx: &DatabaseTransaction) -> Result<String, DbErr> {
    let id = new_id();
    services::Entity::insert(services::ActiveModel {
        id: Set(id.clone()),
        name: Set(id.clone()),
        ..Default::default()
    })
    .exec(tx)
    .await?;
    Ok(id)
}

async fn route(tx: &DatabaseTransaction, service_id: &str) -> Result<String, DbErr> {
    let id = new_id();
    routes::Entity::insert(routes::ActiveModel {
        id: Set(id.clone()),
        service_id: Set(service_id.to_owned()),
        name: Set(id.clone()),
        ..Default::default()
    })
    .exec(tx)
    .await?;
    Ok(id)
}

async fn plugin(
    tx: &DatabaseTransaction,
    service_id: &str,
    route_id: Option<&str>,
    name: &str,
) -> Result<String, DbErr> {
    let id = new_id();
    plugins::Entity::insert(plugins::ActiveModel {
        id: Set(id.clone()),
        service_id: Set(service_id.to_owned()),
        route_id: Set(route_id.map(str::to_owned)),
        name: Set(name.to_owned()),
        config: Set(json!({})),
        enabled: Set(true),
    })
    .exec(tx)
    .await?;
    Ok(id)
}

/// Runs `attempt` in a savepoint and reports whether PostgreSQL rejected it.
async fn rejected<T>(
    tx: &DatabaseTransaction,
    attempt: impl AsyncFnOnce(&DatabaseTransaction) -> Result<T, DbErr>,
) -> Result<bool, DbErr> {
    let savepoint = tx.begin().await?;
    let rejected = attempt(&savepoint).await.is_err();
    savepoint.rollback().await?;
    Ok(rejected)
}

async fn count(tx: &DatabaseTransaction, service_id: &str) -> Result<u64, DbErr> {
    plugins::Entity::find()
        .filter(plugins::Column::ServiceId.eq(service_id))
        .count(tx)
        .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn plugin_scope_is_unique_per_service_route_and_name() -> Result<(), Box<dyn Error>> {
    env::var("DATABASE_URL")?;
    let db = connect(&DatabaseConfig::from_env()?).await?;
    let tx = db.begin().await?;
    let orders = service(&tx).await?;
    let first = route(&tx, &orders).await?;
    let second = route(&tx, &orders).await?;

    plugin(&tx, &orders, None, "correlation-id").await?;
    assert!(
        rejected(&tx, async |tx| plugin(tx, &orders, None, "correlation-id")
            .await)
        .await?,
        "a second service-level plugin with the same name was stored"
    );
    plugin(&tx, &orders, Some(&first), "correlation-id").await?;
    plugin(&tx, &orders, Some(&second), "correlation-id").await?;
    assert!(
        rejected(&tx, async |tx| plugin(
            tx,
            &orders,
            Some(&first),
            "correlation-id"
        )
        .await)
        .await?
    );
    plugin(&tx, &orders, Some(&first), "request-size-limiting").await?;
    assert_eq!(count(&tx, &orders).await?, 4);

    tx.rollback().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn deleting_a_route_or_service_removes_its_plugins() -> Result<(), Box<dyn Error>> {
    env::var("DATABASE_URL")?;
    let db = connect(&DatabaseConfig::from_env()?).await?;
    let tx = db.begin().await?;
    let orders = service(&tx).await?;
    let checkout = route(&tx, &orders).await?;
    plugin(&tx, &orders, None, "correlation-id").await?;
    plugin(&tx, &orders, Some(&checkout), "request-size-limiting").await?;

    routes::Entity::delete_by_id(checkout).exec(&tx).await?;
    let remaining = plugins::Entity::find()
        .filter(plugins::Column::ServiceId.eq(&orders))
        .all(&tx)
        .await?;
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].route_id, None);

    services::Entity::delete_by_id(orders.clone())
        .exec(&tx)
        .await?;
    assert_eq!(count(&tx, &orders).await?, 0);

    tx.rollback().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn rejects_non_object_config_and_routes_of_other_services() -> Result<(), Box<dyn Error>> {
    env::var("DATABASE_URL")?;
    let db = connect(&DatabaseConfig::from_env()?).await?;
    let tx = db.begin().await?;
    let orders = service(&tx).await?;
    let billing = service(&tx).await?;
    let billing_route = route(&tx, &billing).await?;

    assert!(
        rejected(&tx, async |tx| plugin(
            tx,
            &orders,
            Some(&billing_route),
            "correlation-id"
        )
        .await)
        .await?,
        "a plugin referenced another service's route"
    );
    assert!(
        rejected(&tx, async |tx| {
            plugins::Entity::insert(plugins::ActiveModel {
                id: Set(new_id()),
                service_id: Set(orders.clone()),
                route_id: Set(None),
                name: Set("correlation-id".to_owned()),
                config: Set(json!([1, 2])),
                enabled: Set(true),
            })
            .exec(tx)
            .await
        })
        .await?,
        "a non-object config was stored"
    );

    tx.rollback().await?;
    Ok(())
}
