#![allow(elided_lifetimes_in_paths)]

use sea_orm_migration::{prelude::*, sea_query::extension::postgres::PgBinOper};

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .create_table(
                Table::create()
                    // One row per running proxy process, kept alive by its heartbeat.
                    .table("proxy_instances")
                    .col(
                        ColumnDef::new("id")
                            .string_len(26)
                            .not_null()
                            .primary_key()
                            .check(Expr::col("id").binary(
                                PgBinOper::Regex,
                                "^[01234567][0123456789ABCDEFGHJKMNPQRSTVWXYZ]{25}$",
                            )),
                    )
                    .col(ColumnDef::new("railway_replica_id").text().null())
                    .col(ColumnDef::new("region").text().not_null())
                    .col(ColumnDef::new("address").text().not_null())
                    .col(port("http_port").not_null())
                    .col(port("https_port").null())
                    .col(
                        ColumnDef::new("started_at")
                            .timestamp_with_time_zone()
                            .not_null()
                            .default(Expr::current_timestamp()),
                    )
                    // Not indexed: the table stays small, and unindexed updates stay HOT.
                    .col(
                        ColumnDef::new("heartbeat_at")
                            .timestamp_with_time_zone()
                            .not_null()
                            .default(Expr::current_timestamp()),
                    )
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .drop_table(Table::drop().table("proxy_instances").to_owned())
            .await
    }
}

fn port(column: &'static str) -> ColumnDef {
    ColumnDef::new(column)
        .integer()
        .check(Expr::col(column).between(1, 65_535))
        .to_owned()
}
