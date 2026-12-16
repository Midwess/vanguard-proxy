#![allow(elided_lifetimes_in_paths)]

//! Drops `middleware_bindings`: named middleware in versioned service rules replaces the
//! per-consumer binding, and gateway signatures replace its HMAC secret. Rows, secrets
//! included, are not migrated.

use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .drop_table(Table::drop().table("middleware_bindings").to_owned())
            .await
    }

    async fn down(&self, _: &SchemaManager) -> Result<(), DbErr> {
        Err(DbErr::Migration(
            "middleware bindings and their signing secrets were dropped; named middleware replaces them"
                .into(),
        ))
    }
}
