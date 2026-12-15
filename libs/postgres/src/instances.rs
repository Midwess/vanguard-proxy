//! The proxy instance registry. Each running proxy keeps its row alive with a heartbeat,
//! and counts as live while that heartbeat is recent by the database clock, so clock skew
//! between instances never matters.

use crate::models::proxy_instances::{self, Column, Entity, Model};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DbErr, EntityTrait, QueryFilter, QueryOrder, Set,
    sea_query::{Expr, ExprTrait, Func, OnConflict},
};
use std::{net::IpAddr, time::Duration};

/// How often a running instance extends its lease.
pub const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);
/// How long an instance stays live after its last heartbeat.
pub const LEASE: Duration = Duration::from_secs(15);
/// Rows whose lease expired longer ago than this are deleted when an instance purges.
const KEEP_EXPIRED: Duration = Duration::from_secs(600);

/// What one proxy instance advertises about itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Registration {
    pub id: String,
    pub railway_replica_id: Option<String>,
    pub region: String,
    pub address: IpAddr,
    pub http_port: u16,
    pub https_port: Option<u16>,
}

/// Creates the instance's row or extends its lease. A row removed while the instance was
/// paused is created again, so the first heartbeat is also the registration.
pub async fn heartbeat(db: &impl ConnectionTrait, instance: &Registration) -> Result<(), DbErr> {
    let row = proxy_instances::ActiveModel {
        id: Set(instance.id.clone()),
        railway_replica_id: Set(instance.railway_replica_id.clone()),
        region: Set(instance.region.clone()),
        address: Set(instance.address.to_string()),
        http_port: Set(i32::from(instance.http_port)),
        https_port: Set(instance.https_port.map(i32::from)),
        // `started_at` and `heartbeat_at` take the database's CURRENT_TIMESTAMP.
        ..Default::default()
    };
    Entity::insert(row)
        .on_conflict(
            OnConflict::column(Column::Id)
                .value(Column::HeartbeatAt, Expr::current_timestamp())
                .to_owned(),
        )
        .exec_without_returning(db)
        .await?;
    Ok(())
}

/// Removes the instance at once, ahead of a graceful stop.
pub async fn deregister(db: &impl ConnectionTrait, id: &str) -> Result<(), DbErr> {
    Entity::delete_by_id(id).exec(db).await?;
    Ok(())
}

/// Instances whose lease has not expired, optionally in one region, ordered by ID.
pub async fn live(db: &impl ConnectionTrait, region: Option<&str>) -> Result<Vec<Model>, DbErr> {
    let mut query = Entity::find().filter(Expr::col(Column::HeartbeatAt).gt(ago(LEASE)));
    if let Some(region) = region {
        query = query.filter(Column::Region.eq(region));
    }
    query.order_by_asc(Column::Id).all(db).await
}

/// Deletes rows left by instances that stopped without deregistering long ago.
pub async fn purge_expired(db: &impl ConnectionTrait) -> Result<u64, DbErr> {
    let deleted = Entity::delete_many()
        .filter(Expr::col(Column::HeartbeatAt).lt(ago(KEEP_EXPIRED)))
        .exec(db)
        .await?;
    Ok(deleted.rows_affected)
}

/// `CURRENT_TIMESTAMP - duration`, computed by PostgreSQL.
pub fn ago(duration: Duration) -> Expr {
    Expr::current_timestamp().sub(interval(duration))
}

/// `CURRENT_TIMESTAMP + duration`, computed by PostgreSQL.
pub fn from_now(duration: Duration) -> Expr {
    Expr::current_timestamp().add(interval(duration))
}

/// A PostgreSQL interval of `duration`.
fn interval(duration: Duration) -> Expr {
    // make_interval(years, months, weeks, days, hours, mins, secs)
    Func::cust("make_interval")
        .args([
            Expr::val(0),
            Expr::val(0),
            Expr::val(0),
            Expr::val(0),
            Expr::val(0),
            Expr::val(0),
            Expr::val(duration.as_secs_f64()),
        ])
        .into()
}
