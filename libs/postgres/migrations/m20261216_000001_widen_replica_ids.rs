#![allow(elided_lifetimes_in_paths)]

//! Replica IDs become client-chosen natural keys of up to 128 characters.
//!
//! Admin validates the replica ID format; no database CHECK replaces the ULID one,
//! because SeaQuery cannot add a CHECK to an existing table. Widening a `varchar` in place
//! keeps both tables, their grants, and the membership foreign key, which PostgreSQL
//! rebuilds under the same name when the referenced column type changes.

use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // Drop the ULID CHECK first so the type change does not carry it.
        manager
            .alter_table(
                Table::alter()
                    .table("replicas")
                    .drop_constraint("replicas_id_check")
                    .to_owned(),
            )
            .await?;
        resize_replica_ids(manager, 128).await
    }

    /// Fails, leaving the schema unchanged, while any replica ID is longer than 26
    /// characters. The ULID CHECK is not restored.
    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        resize_replica_ids(manager, 26).await
    }
}

async fn resize_replica_ids(manager: &SchemaManager<'_>, length: u32) -> Result<(), DbErr> {
    for (table, column) in [
        ("replicas", "id"),
        ("replica_group_memberships", "replica_id"),
    ] {
        manager
            .alter_table(
                Table::alter()
                    .table(table)
                    .modify_column(ColumnDef::new(column).string_len(length).not_null())
                    .to_owned(),
            )
            .await?;
    }
    Ok(())
}
