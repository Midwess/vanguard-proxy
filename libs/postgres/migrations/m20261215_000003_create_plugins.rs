#![allow(elided_lifetimes_in_paths)]

use sea_orm_migration::prelude::*;
use sea_query::extension::postgres::PgBinOper;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .create_table(
                Table::create()
                    .table("plugins")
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
                    .col(ColumnDef::new("service_id").string_len(26).not_null())
                    .col(ColumnDef::new("route_id").string_len(26))
                    .col(ColumnDef::new("name").text().not_null())
                    .col(
                        ColumnDef::new("config")
                            .json_binary()
                            .not_null()
                            .default("{}"),
                    )
                    .col(ColumnDef::new("enabled").boolean().not_null().default(true))
                    .check(
                        Func::cust("jsonb_typeof")
                            .arg(Expr::col("config"))
                            .eq("object"),
                    )
                    .foreign_key(
                        ForeignKey::create()
                            .from("plugins", "service_id")
                            .to("services", "id")
                            .on_delete(ForeignKeyAction::Cascade),
                    )
                    // MATCH SIMPLE skips the check for service-level plugins (NULL route_id),
                    // and requires a route-level plugin's route to belong to the same service.
                    .foreign_key(
                        ForeignKey::create()
                            .from("plugins", ("service_id", "route_id"))
                            .to("routes", ("service_id", "id"))
                            .on_delete(ForeignKeyAction::Cascade),
                    )
                    .to_owned(),
            )
            .await?;
        // One plugin of each name per scope; NULLS NOT DISTINCT makes service-level
        // plugins (route_id IS NULL) collide with each other too.
        manager
            .create_index(
                Index::create()
                    .name("plugins_scope_name_key")
                    .table("plugins")
                    .col("service_id")
                    .col("route_id")
                    .col("name")
                    .unique()
                    .nulls_not_distinct()
                    .to_owned(),
            )
            .await?;
        manager
            .alter_table(
                Table::alter()
                    .table("services")
                    .drop_column("plugins")
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .drop_table(Table::drop().table("plugins").to_owned())
            .await?;
        manager
            .alter_table(
                Table::alter()
                    .table("services")
                    .add_column(
                        ColumnDef::new("plugins")
                            .array(ColumnType::Text)
                            .not_null()
                            .default(Vec::<String>::new()),
                    )
                    .to_owned(),
            )
            .await
    }
}
