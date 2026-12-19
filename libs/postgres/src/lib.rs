//! SeaORM connections, migrations, and generated PostgreSQL entities.

pub use sea_orm::DatabaseConnection;
use sea_orm::{ConnectOptions, Database, DbErr};
use std::time::Duration;
use vanguard_config::DatabaseConfig;

pub mod instances;
pub mod managed_tls;
pub mod migration_command;
#[path = "../migrations/mod.rs"]
pub mod migrations;
#[path = "../models/mod.rs"]
pub mod models;
pub mod named_middleware;
pub mod replicas;
pub mod revision;
pub mod routing;
pub mod service_rules;
pub mod signing_keys;

/// The PostgreSQL server's host and port from the connection URL.
pub fn server_address(config: &DatabaseConfig) -> Option<(String, u16)> {
    let url = url::Url::parse(config.url()).ok()?;
    let host = match url.host()? {
        url::Host::Domain(domain) => domain.to_owned(),
        url::Host::Ipv4(ip) => ip.to_string(),
        url::Host::Ipv6(ip) => ip.to_string(),
    };
    Some((host, url.port().unwrap_or(5432)))
}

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
