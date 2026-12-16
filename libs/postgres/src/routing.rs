//! Read-only router configuration from a single PostgreSQL snapshot.

use crate::{
    connect, managed_tls,
    models::{
        caller_group_networks, caller_groups, plugins, replica_group_memberships, replica_groups,
        replicas, routes, service_versions, services, tls_certificates,
    },
    revision, signing_keys,
};
use sea_orm::{
    AccessMode, ColumnTrait, DatabaseConnection, DbErr, EntityTrait, IsolationLevel, JoinType,
    QueryFilter, QuerySelect, RelationTrait, TransactionTrait, sqlx,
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
    /// Each service's current version. Its rules hold the middleware chains and the named
    /// middleware the service provides; routes, plugins and replica groups are read from
    /// their own tables, which hold the same version's rules.
    pub current_versions: Vec<service_versions::Model>,
    /// Unexpired managed certificates, for the HTTPS listener.
    pub certificates: Vec<tls_certificates::Model>,
    /// The active signing key, private key included. Never logged.
    pub signing_key: Option<crate::models::signing_keys::Model>,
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
            current_versions: service_versions::Entity::find()
                .join(
                    JoinType::InnerJoin,
                    services::Relation::ServiceVersions.def().rev(),
                )
                .all(&tx)
                .await?,
            certificates: managed_tls::current_certificates(&tx).await?,
            signing_key: signing_keys::active(&tx).await?,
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
