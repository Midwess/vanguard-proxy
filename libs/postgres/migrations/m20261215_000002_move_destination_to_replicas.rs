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
                    .table("replicas")
                    .drop_constraint("replicas_check")
                    .to_owned(),
            )
            .await?;

        // Preserve the old port, authority, and base path on replicas that used the service URL.
        let inherited_url = Query::select()
            .column(("services", "url"))
            .from("services")
            .and_where(Expr::col(("services", "id")).equals(("replicas", "service_id")))
            .to_owned();
        manager
            .exec_stmt(
                Query::update()
                    .table("replicas")
                    .value("url", inherited_url)
                    .and_where(Expr::col("url").is_null())
                    .to_owned(),
            )
            .await?;

        manager
            .alter_table(
                Table::alter()
                    .table("replicas")
                    .modify_column(ColumnDef::new("url").text().not_null())
                    .to_owned(),
            )
            .await?;
        manager
            .alter_table(
                Table::alter()
                    .table("services")
                    .drop_column("url")
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, _: &SchemaManager) -> Result<(), DbErr> {
        Err(DbErr::Migration(
            "independent replica destinations cannot be rolled back to one service URL".into(),
        ))
    }
}
