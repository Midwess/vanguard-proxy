#![allow(elided_lifetimes_in_paths)]

use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // A leading part of `path_prefix` to remove before forwarding, for routes like
        // Hero's `proto_namespace_capture` that strip less than they match.
        manager
            .alter_table(
                Table::alter()
                    .table("routes")
                    .add_column(ColumnDef::new("strip_prefix").text())
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .alter_table(
                Table::alter()
                    .table("routes")
                    .drop_column("strip_prefix")
                    .to_owned(),
            )
            .await
    }
}
