use sea_orm::{
    AccessMode, ConnectionTrait, DatabaseConnection, DbErr, IsolationLevel, TransactionTrait,
    sea_query::{Func, Query},
};
use sea_orm_migration::prelude::*;

/// Serializes migration discovery and application across gateway instances.
pub async fn apply_pending(db: &DatabaseConnection) -> Result<(), DbErr> {
    let transaction = db
        .begin_with_config(
            Some(IsolationLevel::ReadCommitted),
            Some(AccessMode::ReadWrite),
        )
        .await?;
    transaction
        .execute(
            &Query::select()
                .expr(Func::cust("pg_advisory_xact_lock").arg(i64::from_be_bytes(*b"VANGUARD")))
                .to_owned(),
        )
        .await?;
    Migrator::up(&transaction, None).await?;
    transaction.commit().await
}

mod m20261214_000001_create_gateway_config;
mod m20261215_000001_add_config_revision;
mod m20261215_000002_move_destination_to_replicas;
mod m20261215_000003_create_plugins;
mod m20261215_000004_add_forwarding_settings;
mod m20261215_000005_add_route_strip_prefix;
mod m20261215_000006_add_middleware_settings;
mod m20261215_000007_create_proxy_instances;
mod m20261215_000008_create_managed_tls;
mod m20261216_000001_widen_replica_ids;
mod m20261216_000002_add_service_versions;
mod m20261216_000003_drop_middleware_bindings;
mod m20261216_000004_create_signing_keys;
mod m20261218_000001_add_replica_readiness;

pub use m20261216_000002_add_service_versions::backfill_legacy_versions;

/// The ordered Vanguard PostgreSQL migrations.
pub struct Migrator;

impl MigratorTrait for Migrator {
    fn migrations() -> Vec<Box<dyn MigrationTrait>> {
        vec![
            Box::new(m20261214_000001_create_gateway_config::Migration),
            Box::new(m20261215_000001_add_config_revision::Migration),
            Box::new(m20261215_000002_move_destination_to_replicas::Migration),
            Box::new(m20261215_000003_create_plugins::Migration),
            Box::new(m20261215_000004_add_forwarding_settings::Migration),
            Box::new(m20261215_000005_add_route_strip_prefix::Migration),
            Box::new(m20261215_000006_add_middleware_settings::Migration),
            Box::new(m20261215_000007_create_proxy_instances::Migration),
            Box::new(m20261215_000008_create_managed_tls::Migration),
            Box::new(m20261216_000001_widen_replica_ids::Migration),
            Box::new(m20261216_000002_add_service_versions::Migration),
            Box::new(m20261216_000003_drop_middleware_bindings::Migration),
            Box::new(m20261216_000004_create_signing_keys::Migration),
            Box::new(m20261218_000001_add_replica_readiness::Migration),
        ]
    }
}
