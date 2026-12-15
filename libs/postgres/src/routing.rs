//! Read-only router configuration from a single PostgreSQL snapshot.

use crate::{
    connect, managed_tls,
    models::{
        caller_group_networks, caller_groups, middleware_bindings, plugins,
        replica_group_memberships, replica_groups, replicas, routes, services, tls_certificates,
    },
    revision,
};
use sea_orm::{
    AccessMode, ColumnTrait, DatabaseConnection, DbErr, EntityTrait, IsolationLevel, QueryFilter,
    TransactionTrait, sqlx,
};
use vanguard_config::DatabaseConfig;

pub struct Reader(DatabaseConnection);

#[derive(Default)]
pub struct SnapshotRows {
    pub revision: i64,
    pub services: Vec<services::Model>,
    pub routes: Vec<routes::Model>,
    /// Enabled plugins only.
    pub plugins: Vec<plugins::Model>,
    /// Names for logs; classification uses `networks`.
    pub caller_groups: Vec<caller_groups::Model>,
    pub networks: Vec<caller_group_networks::Model>,
    pub replica_groups: Vec<replica_groups::Model>,
    pub memberships: Vec<replica_group_memberships::Model>,
    pub replicas: Vec<replicas::Model>,
    pub middleware: Vec<middleware_bindings::Model>,
    /// Unexpired managed certificates, for the HTTPS listener.
    pub certificates: Vec<tls_certificates::Model>,
}

impl Reader {
    pub async fn connect(config: &DatabaseConfig) -> Result<Self, DbErr> {
        connect(config).await.map(Self)
    }

    /// Reads the revision and its router rows together. Skip loading rows when unchanged.
    pub async fn load(&self, after: Option<i64>) -> Result<Option<SnapshotRows>, DbErr> {
        let tx = self
            .0
            .begin_with_config(
                Some(IsolationLevel::RepeatableRead),
                Some(AccessMode::ReadOnly),
            )
            .await?;
        let revision = revision::current(&tx).await?;
        if after.is_some_and(|previous| revision <= previous) {
            tx.commit().await?;
            return Ok(None);
        }
        let rows = SnapshotRows {
            revision,
            services: services::Entity::find().all(&tx).await?,
            routes: routes::Entity::find().all(&tx).await?,
            plugins: plugins::Entity::find()
                .filter(plugins::Column::Enabled.eq(true))
                .all(&tx)
                .await?,
            caller_groups: caller_groups::Entity::find().all(&tx).await?,
            networks: caller_group_networks::Entity::find().all(&tx).await?,
            replica_groups: replica_groups::Entity::find().all(&tx).await?,
            memberships: replica_group_memberships::Entity::find().all(&tx).await?,
            replicas: replicas::Entity::find().all(&tx).await?,
            middleware: middleware_bindings::Entity::find().all(&tx).await?,
            certificates: managed_tls::current_certificates(&tx).await?,
        };
        tx.commit().await?;
        Ok(Some(rows))
    }

    /// Subscribes on its own pooled session, leaving another connection for reads.
    pub async fn listen(&self) -> Result<Changes, sqlx::Error> {
        let mut listener = revision::listen(&self.0).await?;
        listener.eager_reconnect(false);
        Ok(Changes(listener))
    }
}

pub struct Changes(sqlx::postgres::PgListener);

impl Changes {
    /// A missing notification means the session disconnected; read the stored revision again.
    pub async fn next(&mut self) -> Result<Option<i64>, sqlx::Error> {
        Ok(self
            .0
            .try_recv()
            .await?
            .and_then(|notice| notice.payload().parse().ok()))
    }
}
