//! Durable configuration changes and PostgreSQL reload notifications.

use crate::models::gateway_revision::{Column, Entity};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseConnection, DatabaseTransaction, DbErr, EntityTrait,
    QueryFilter, QuerySelect,
    sea_query::{Expr, ExprTrait, Func, Query},
    sqlx::{self, postgres::PgListener},
};

const CHANNEL: &str = "vanguard_config";

/// Reads the latest committed revision, or the revision of the given transaction snapshot.
pub async fn current(db: &impl ConnectionTrait) -> Result<i64, DbErr> {
    Entity::find_by_id(true)
        .select_only()
        .column(Column::Revision)
        .into_tuple()
        .one(db)
        .await?
        .ok_or_else(|| DbErr::RecordNotFound("gateway revision".into()))
}

/// Locks the revision row until the transaction ends (`SELECT ... FOR UPDATE`), so writes
/// that check global state, such as middleware name claims, run one at a time. Take it
/// after any service row lock: [`advance`] updates the same row at commit, so the lock
/// order stays service, then revision.
pub async fn lock(tx: &DatabaseTransaction) -> Result<i64, DbErr> {
    Entity::find_by_id(true)
        .select_only()
        .column(Column::Revision)
        .lock_exclusive()
        .into_tuple()
        .one(tx)
        .await?
        .ok_or_else(|| DbErr::RecordNotFound("gateway revision".into()))
}

/// Advances the revision and schedules a notification that PostgreSQL emits only on commit.
pub async fn advance(tx: &DatabaseTransaction) -> Result<i64, DbErr> {
    let revision = Entity::update_many()
        .col_expr(Column::Revision, Expr::col(Column::Revision).add(1_i64))
        .filter(Column::Singleton.eq(true))
        .exec_with_returning(tx)
        .await?
        .pop()
        .ok_or_else(|| DbErr::RecordNotFound("gateway revision".into()))?
        .revision;
    tx.execute(
        &Query::select()
            .expr(
                Func::cust("pg_notify")
                    .arg(CHANNEL)
                    .arg(revision.to_string()),
            )
            .to_owned(),
    )
    .await?;
    Ok(revision)
}

/// Subscribes on a dedicated PostgreSQL session. Read `current` after subscribing
/// and after notifications or reconnects; notifications are not a durable log.
pub async fn listen(db: &DatabaseConnection) -> Result<PgListener, sqlx::Error> {
    let mut listener = PgListener::connect_with(db.get_postgres_connection_pool()).await?;
    listener.listen(CHANNEL).await?;
    Ok(listener)
}
