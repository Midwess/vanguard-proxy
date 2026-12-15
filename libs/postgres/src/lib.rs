//! SeaORM connections, migrations, and generated PostgreSQL entities.

use sea_orm::{ConnectOptions, Database, DatabaseConnection, DbErr};
use std::time::Duration;
use vanguard_config::DatabaseConfig;

pub mod instances;
#[path = "../migrations/mod.rs"]
pub mod migrations;
#[path = "../models/mod.rs"]
pub mod models;
pub mod replicas;
pub mod revision;
pub mod routing;

/// Generates a canonical ULID for a new row with a surrogate primary key.
pub fn new_id() -> String {
    ulid::Ulid::generate().to_string()
}

/// Opens a small pool for gateway configuration reads and writes.
pub async fn connect(config: &DatabaseConfig) -> Result<DatabaseConnection, DbErr> {
    Database::connect(options(config)).await
}

/// Configures a pool without dialing PostgreSQL until the first query.
pub async fn connect_lazy(config: &DatabaseConfig) -> Result<DatabaseConnection, DbErr> {
    let mut options = options(config);
    options.connect_lazy(true);
    Database::connect(options).await
}

fn options(config: &DatabaseConfig) -> ConnectOptions {
    let mut options = ConnectOptions::new(config.url());
    options
        .min_connections(0)
        .max_connections(2)
        .connect_timeout(Duration::from_secs(5))
        .acquire_timeout(Duration::from_secs(5))
        .sqlx_logging(false);
    options
}
