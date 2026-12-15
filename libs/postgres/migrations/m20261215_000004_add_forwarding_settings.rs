#![allow(elided_lifetimes_in_paths)]

use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

const TIMEOUTS: [&str; 3] = ["connect_timeout_ms", "write_timeout_ms", "read_timeout_ms"];

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // How a matched request is rewritten for its replica (Kong route semantics).
        manager
            .alter_table(
                Table::alter()
                    .table("routes")
                    .add_column(
                        ColumnDef::new("strip_path")
                            .boolean()
                            .not_null()
                            .default(false),
                    )
                    .add_column(
                        ColumnDef::new("preserve_host")
                            .boolean()
                            .not_null()
                            .default(false),
                    )
                    // Listener names the route accepts; empty accepts every listener.
                    .add_column(
                        ColumnDef::new("listeners")
                            .array(ColumnType::Text)
                            .not_null()
                            .default(Vec::<String>::new()),
                    )
                    .to_owned(),
            )
            .await?;

        // Upstream attempt limits, with Kong's service defaults.
        let mut services = Table::alter().table("services").to_owned();
        services.add_column(
            ColumnDef::new("retries")
                .small_integer()
                .not_null()
                .default(5)
                .check(Expr::col("retries").gte(0)),
        );
        for timeout in TIMEOUTS {
            services.add_column(
                ColumnDef::new(timeout)
                    .integer()
                    .not_null()
                    .default(60_000)
                    .check(Expr::col(timeout).gt(0)),
            );
        }
        manager.alter_table(services).await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let mut services = Table::alter().table("services").to_owned();
        services.drop_column("retries");
        for timeout in TIMEOUTS {
            services.drop_column(timeout);
        }
        manager.alter_table(services).await?;
        manager
            .alter_table(
                Table::alter()
                    .table("routes")
                    .drop_column("strip_path")
                    .drop_column("preserve_host")
                    .drop_column("listeners")
                    .to_owned(),
            )
            .await
    }
}
