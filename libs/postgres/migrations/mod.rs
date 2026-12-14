use sea_orm_migration::prelude::*;

mod m20261214_000001_create_gateway_config;

/// The ordered Vanguard PostgreSQL migrations.
pub struct Migrator;

impl MigratorTrait for Migrator {
    fn migrations() -> Vec<Box<dyn MigrationTrait>> {
        vec![Box::new(m20261214_000001_create_gateway_config::Migration)]
    }
}
