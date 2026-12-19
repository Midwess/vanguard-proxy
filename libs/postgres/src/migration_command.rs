//! Manual migrations from the gateway and the standalone development command.

use crate::{
    connect,
    migrations::{Migrator, apply_pending},
};
use sea_orm_migration::MigratorTrait;
use std::{ffi::OsString, io};
use vanguard_config::DatabaseConfig;

pub async fn run(mut args: impl Iterator<Item = OsString>) -> io::Result<()> {
    let command = args.next().unwrap_or_else(|| "up".into());
    let command = match command.to_str() {
        Some(command @ ("up" | "down" | "status")) if args.next().is_none() => command,
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "usage: migrate [up|down|status]",
            ));
        }
    };

    let database = DatabaseConfig::from_env().map_err(io::Error::other)?;
    let db = connect(&database).await.map_err(io::Error::other)?;
    match command {
        "up" => {
            apply_pending(&db).await.map_err(io::Error::other)?;
            println!("Migrations are up to date.");
        }
        "down" => {
            Migrator::down(&db, Some(1))
                .await
                .map_err(io::Error::other)?;
            println!("Rollback completed.");
        }
        _ => {
            for migration in Migrator::get_migration_with_status(&db)
                .await
                .map_err(io::Error::other)?
            {
                println!("{} {}", migration.name(), migration.status());
            }
        }
    }
    Ok(())
}
