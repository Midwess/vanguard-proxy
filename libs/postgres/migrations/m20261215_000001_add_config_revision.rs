#![allow(elided_lifetimes_in_paths)]

use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .create_table(
                Table::create()
                    .table("gateway_revision")
                    .col(
                        ColumnDef::new("singleton")
                            .boolean()
                            .not_null()
                            .primary_key(),
                    )
                    .col(ColumnDef::new("revision").big_integer().not_null())
                    .check(Expr::col("singleton").eq(true))
                    .to_owned(),
            )
            .await?;
        manager
            .exec_stmt(
                Query::insert()
                    .into_table("gateway_revision")
                    .columns(["singleton", "revision"])
                    .values_panic([true.into(), 0_i64.into()])
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .drop_table(Table::drop().table("gateway_revision").to_owned())
            .await
    }
}
