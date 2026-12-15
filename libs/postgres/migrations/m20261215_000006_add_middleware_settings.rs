#![allow(elided_lifetimes_in_paths)]

use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .alter_table(
                Table::alter()
                    .table("middleware_bindings")
                    // HMAC key for signing callbacks. Bindings created before this column
                    // have none and fail closed until a secret is set or rotated.
                    .add_column(ColumnDef::new("signing_secret").binary().null())
                    .add_column(
                        ColumnDef::new("timeout_ms")
                            .integer()
                            .not_null()
                            .default(1_000)
                            .check(Expr::col("timeout_ms").gt(0)),
                    )
                    // Request headers, such as credentials, copied into the callback.
                    .add_column(
                        ColumnDef::new("forward_headers")
                            .array(ColumnType::Text)
                            .not_null()
                            .default(Vec::<String>::new()),
                    )
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .alter_table(
                Table::alter()
                    .table("middleware_bindings")
                    .drop_column("signing_secret")
                    .drop_column("timeout_ms")
                    .drop_column("forward_headers")
                    .to_owned(),
            )
            .await
    }
}
