use sea_orm_migration::MigratorTrait;
use std::{env, error::Error, io};
use vanguard_config::DatabaseConfig;
use vanguard_postgres::{
    connect,
    migrations::{Migrator, apply_pending},
};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut args = env::args().skip(1);
    let command = args.next().unwrap_or_else(|| "up".to_owned());
    if args.next().is_some() || !matches!(command.as_str(), "up" | "down" | "status") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: migrate [up|down|status]",
        )
        .into());
    }

    let db = connect(&DatabaseConfig::from_env()?).await?;
    match command.as_str() {
        "up" => {
            apply_pending(&db).await?;
            println!("Migrations are up to date.");
        }
        "down" => {
            Migrator::down(&db, Some(1)).await?;
            println!("Rollback completed.");
        }
        _ => {
            for migration in Migrator::get_migration_with_status(&db).await? {
                println!("{} {}", migration.name(), migration.status());
            }
        }
    }
    Ok(())
}
