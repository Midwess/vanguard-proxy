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
                    // One ACME account per directory, reused across restarts.
                    .table("acme_accounts")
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
                    .col(ColumnDef::new("directory").text().not_null().unique_key())
                    .col(ColumnDef::new("contact").text().null())
                    .col(ColumnDef::new("credentials").json_binary().not_null())
                    .col(created("created_at"))
                    .to_owned(),
            )
            .await?;
        manager
            .create_table(
                Table::create()
                    // Domains from VANGUARD_TLS_DOMAINS and their maintenance state.
                    .table("managed_domains")
                    .col(
                        ColumnDef::new("domain")
                            .text()
                            .not_null()
                            .primary_key()
                            .check(Expr::col("domain").binary(
                            PgBinOper::Regex,
                            "^[a-z0-9]([a-z0-9-]*[a-z0-9])?(\\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)+$",
                        )),
                    )
                    .col(ColumnDef::new("listed").boolean().not_null().default(true))
                    .col(
                        ColumnDef::new("status")
                            .text()
                            .not_null()
                            .default("pending")
                            .check(Expr::col("status").is_in(["pending", "issued", "failed"])),
                    )
                    .col(
                        ColumnDef::new("failures")
                            .integer()
                            .not_null()
                            .default(0)
                            .check(Expr::col("failures").gte(0)),
                    )
                    .col(ColumnDef::new("last_error").text().null())
                    .col(created("next_attempt_at"))
                    .col(
                        ColumnDef::new("issuing_until")
                            .timestamp_with_time_zone()
                            .null(),
                    )
                    .col(
                        ColumnDef::new("renew_requested_at")
                            .timestamp_with_time_zone()
                            .null(),
                    )
                    .col(created("updated_at"))
                    .to_owned(),
            )
            .await?;
        manager
            .create_table(
                Table::create()
                    // The current certificate per domain, served by every proxy.
                    .table("tls_certificates")
                    .col(ColumnDef::new("domain").text().not_null().primary_key())
                    .col(ColumnDef::new("names").array(ColumnType::Text).not_null())
                    .col(ColumnDef::new("chain_pem").text().not_null())
                    .col(ColumnDef::new("key_pem").text().not_null())
                    .col(
                        ColumnDef::new("not_before")
                            .timestamp_with_time_zone()
                            .not_null(),
                    )
                    .col(
                        ColumnDef::new("not_after")
                            .timestamp_with_time_zone()
                            .not_null(),
                    )
                    .col(created("issued_at"))
                    .check(Expr::col("not_after").gt(Expr::col("not_before")))
                    .foreign_key(
                        ForeignKey::create()
                            .from("tls_certificates", "domain")
                            .to("managed_domains", "domain")
                            .on_delete(ForeignKeyAction::Cascade),
                    )
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        for table in ["tls_certificates", "managed_domains", "acme_accounts"] {
            manager
                .drop_table(Table::drop().table(table).to_owned())
                .await?;
        }
        Ok(())
    }
}

fn created(column: &'static str) -> ColumnDef {
    ColumnDef::new(column)
        .timestamp_with_time_zone()
        .not_null()
        .default(Expr::current_timestamp())
        .to_owned()
}
