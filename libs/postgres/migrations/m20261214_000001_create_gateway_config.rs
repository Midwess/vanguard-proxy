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
                    .table("services")
                    .col(ulid_primary_key())
                    .col(ColumnDef::new("name").text().not_null().unique_key())
                    .col(ColumnDef::new("url").text().not_null())
                    .col(text_array("plugins"))
                    .to_owned(),
            )
            .await?;

        manager
            .create_table(
                Table::create()
                    .table("caller_groups")
                    .col(ulid_primary_key())
                    .col(ColumnDef::new("name").text().not_null().unique_key())
                    .to_owned(),
            )
            .await?;
        manager
            .create_table(
                Table::create()
                    .table("caller_group_networks")
                    .col(ColumnDef::new("network").cidr().not_null().primary_key())
                    .col(ColumnDef::new("caller_group_id").string_len(26).not_null())
                    .foreign_key(
                        ForeignKey::create()
                            .from("caller_group_networks", "caller_group_id")
                            .to("caller_groups", "id")
                            .on_delete(ForeignKeyAction::Cascade),
                    )
                    .to_owned(),
            )
            .await?;
        manager
            .create_table(
                Table::create()
                    .table("routes")
                    .col(ulid_primary_key())
                    .col(service_id())
                    .col(ColumnDef::new("name").text().not_null())
                    .col(ColumnDef::new("priority").integer().not_null().default(0))
                    .col(ColumnDef::new("host").text())
                    .col(ColumnDef::new("path_prefix").text())
                    .col(text_array("methods"))
                    .col(
                        ColumnDef::new("headers")
                            .json_binary()
                            .not_null()
                            .default("{}"),
                    )
                    .col(ColumnDef::new("caller_group_id").string_len(26))
                    .check(
                        Func::cust("jsonb_typeof")
                            .arg(Expr::col("headers"))
                            .eq("object"),
                    )
                    .foreign_key(&mut service_foreign_key("routes"))
                    .foreign_key(
                        ForeignKey::create()
                            .from("routes", "caller_group_id")
                            .to("caller_groups", "id")
                            .on_delete(ForeignKeyAction::Restrict),
                    )
                    .to_owned(),
            )
            .await?;
        unique_for_owner(
            manager,
            "routes",
            "routes_service_name_key",
            "service_id",
            "name",
        )
        .await?;
        unique_for_owner(
            manager,
            "routes",
            "routes_service_id_key",
            "service_id",
            "id",
        )
        .await?;

        manager
            .create_table(
                Table::create()
                    .table("replica_groups")
                    .col(ulid_primary_key())
                    .col(service_id())
                    .col(ColumnDef::new("route_id").string_len(26).not_null())
                    .col(ColumnDef::new("name").text().not_null())
                    .col(ColumnDef::new("priority").integer().not_null().default(0))
                    .foreign_key(
                        ForeignKey::create()
                            .from("replica_groups", ("service_id", "route_id"))
                            .to("routes", ("service_id", "id"))
                            .on_delete(ForeignKeyAction::Cascade),
                    )
                    .to_owned(),
            )
            .await?;
        unique_for_owner(
            manager,
            "replica_groups",
            "replica_groups_route_name_key",
            "route_id",
            "name",
        )
        .await?;
        unique_for_owner(
            manager,
            "replica_groups",
            "replica_groups_service_id_key",
            "service_id",
            "id",
        )
        .await?;
        manager
            .create_table(
                Table::create()
                    .table("replicas")
                    .col(service_id())
                    .col(ulid_column("id"))
                    .col(ColumnDef::new("ip").inet())
                    .col(ColumnDef::new("url").text())
                    .col(ColumnDef::new("weight").integer().not_null().default(1))
                    .check(Expr::col("weight").gt(0))
                    .check(
                        Expr::col("ip")
                            .is_not_null()
                            .and(Expr::col("url").is_null())
                            .or(Expr::col("ip")
                                .is_null()
                                .and(Expr::col("url").is_not_null())),
                    )
                    .check(
                        Func::cust("masklen")
                            .arg(Expr::col("ip"))
                            .eq(CaseStatement::new()
                                .case(Func::cust("family").arg(Expr::col("ip")).eq(4), 32)
                                .finally(128)),
                    )
                    .primary_key(Index::create().col("service_id").col("id"))
                    .foreign_key(&mut service_foreign_key("replicas"))
                    .to_owned(),
            )
            .await?;
        manager
            .create_table(
                Table::create()
                    .table("replica_group_memberships")
                    .col(service_id())
                    .col(ColumnDef::new("replica_id").string_len(26).not_null())
                    .col(ColumnDef::new("replica_group_id").string_len(26).not_null())
                    .primary_key(
                        Index::create()
                            .col("service_id")
                            .col("replica_id")
                            .col("replica_group_id"),
                    )
                    .foreign_key(
                        ForeignKey::create()
                            .from("replica_group_memberships", ("service_id", "replica_id"))
                            .to("replicas", ("service_id", "id"))
                            .on_delete(ForeignKeyAction::Cascade),
                    )
                    .foreign_key(
                        ForeignKey::create()
                            .from(
                                "replica_group_memberships",
                                ("service_id", "replica_group_id"),
                            )
                            .to("replica_groups", ("service_id", "id"))
                            .on_delete(ForeignKeyAction::Cascade),
                    )
                    .to_owned(),
            )
            .await?;
        manager
            .create_index(
                Index::create()
                    .name("replica_group_memberships_group_idx")
                    .table("replica_group_memberships")
                    .col("service_id")
                    .col("replica_group_id")
                    .to_owned(),
            )
            .await?;
        manager
            .create_table(
                Table::create()
                    .table("middleware_bindings")
                    .col(service_id().primary_key())
                    .col(ColumnDef::new("callback_url").text().not_null())
                    .foreign_key(&mut service_foreign_key("middleware_bindings"))
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        for table in [
            "middleware_bindings",
            "replica_group_memberships",
            "replicas",
            "replica_groups",
            "routes",
            "caller_group_networks",
            "caller_groups",
            "services",
        ] {
            manager
                .drop_table(Table::drop().table(table).to_owned())
                .await?;
        }
        Ok(())
    }
}

fn ulid_primary_key() -> ColumnDef {
    ulid_column("id").primary_key().to_owned()
}

fn ulid_column(column: &'static str) -> ColumnDef {
    ColumnDef::new(column)
        .string_len(26)
        .not_null()
        .check(Expr::col(column).binary(
            PgBinOper::Regex,
            "^[01234567][0123456789ABCDEFGHJKMNPQRSTVWXYZ]{25}$",
        ))
        .to_owned()
}

async fn unique_for_owner(
    manager: &SchemaManager<'_>,
    table: &'static str,
    index: &'static str,
    owner: &'static str,
    column: &'static str,
) -> Result<(), DbErr> {
    manager
        .create_index(
            Index::create()
                .name(index)
                .table(table)
                .col(owner)
                .col(column)
                .unique()
                .to_owned(),
        )
        .await
}

fn service_id() -> ColumnDef {
    ColumnDef::new("service_id")
        .string_len(26)
        .not_null()
        .to_owned()
}

fn service_foreign_key(table: &'static str) -> ForeignKeyCreateStatement {
    ForeignKey::create()
        .from(table, "service_id")
        .to("services", "id")
        .on_delete(ForeignKeyAction::Cascade)
        .to_owned()
}

fn text_array(column: &'static str) -> ColumnDef {
    ColumnDef::new(column)
        .array(ColumnType::Text)
        .not_null()
        .default(Vec::<String>::new())
        .to_owned()
}
