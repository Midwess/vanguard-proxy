//! Persistence for service-scoped replica registration.

use crate::models::{replica_group_memberships, replica_groups, replicas};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DbErr, EntityTrait, NotSet, QueryFilter, Set,
    sea_query::{Expr, ExprTrait, OnConflict, Query, extension::postgres::PgFunc},
};
use std::{
    net::{IpAddr, SocketAddr},
    num::NonZeroU16,
};
use url::Url;

/// The address to store after validating the replica registration request.
pub struct ReplicaAddress {
    ip: Option<IpAddr>,
    url: Url,
}

#[derive(Debug, thiserror::Error)]
pub enum ReplicaAddressError {
    #[error("set detect_ip=false to register a URL")]
    UrlRequiresOptOut,
    #[error("url is required when detect_ip is false")]
    MissingUrl,
    #[error("port is required for an IP-detected replica")]
    MissingPort,
    #[error("set the port in the URL for URL-backed replicas")]
    PortRequiresIp,
    #[error("set the protocol in the URL for URL-backed replicas")]
    ProtocolRequiresIp,
    #[error(
        "url must be an HTTP or gRPC endpoint with a host and without credentials or a fragment"
    )]
    InvalidUrl,
}

impl ReplicaAddress {
    /// Uses the IP observed by Vanguard unless the request explicitly opts out.
    pub fn from_registration(
        observed_ip: IpAddr,
        detect_ip: Option<bool>,
        url: Option<&str>,
        port: Option<NonZeroU16>,
        protocol: Option<&str>,
    ) -> Result<Self, ReplicaAddressError> {
        if detect_ip.unwrap_or(true) {
            if url.is_some() {
                return Err(ReplicaAddressError::UrlRequiresOptOut);
            }
            let port = port.ok_or(ReplicaAddressError::MissingPort)?;
            let socket = SocketAddr::new(observed_ip, port.get());
            let protocol = protocol.unwrap_or("http");
            if !supported_protocol(protocol) {
                return Err(ReplicaAddressError::InvalidUrl);
            }
            return Self::from_stored(Some(observed_ip), &format!("{protocol}://{socket}/"));
        }
        if port.is_some() {
            return Err(ReplicaAddressError::PortRequiresIp);
        }
        if protocol.is_some() {
            return Err(ReplicaAddressError::ProtocolRequiresIp);
        }
        Self::from_stored(None, url.ok_or(ReplicaAddressError::MissingUrl)?)
    }

    /// Keeps a replica's existing destination when updating unrelated fields.
    pub fn from_stored(ip: Option<IpAddr>, url: &str) -> Result<Self, ReplicaAddressError> {
        let url = Url::parse(url).map_err(|_| ReplicaAddressError::InvalidUrl)?;
        if !supported_protocol(url.scheme())
            || url.host().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
            || url.port() == Some(0)
        {
            return Err(ReplicaAddressError::InvalidUrl);
        }
        Ok(Self { ip, url })
    }

    /// Returns the transport scheme of the destination.
    pub fn protocol(&self) -> &str {
        self.url.scheme()
    }

    /// Returns the explicit or standard dial port of the destination.
    pub fn port(&self) -> u16 {
        self.url.port().unwrap_or_else(|| match self.protocol() {
            "https" | "grpcs" => 443,
            _ => 80,
        })
    }

    /// Changes the dial port without changing the existing protocol or authority.
    pub fn with_port(mut self, port: NonZeroU16) -> Result<Self, ReplicaAddressError> {
        if self.ip.is_none() {
            return Err(ReplicaAddressError::PortRequiresIp);
        }
        self.url
            .set_port(Some(port.get()))
            .map_err(|_| ReplicaAddressError::InvalidUrl)?;
        Ok(self)
    }
}

fn supported_protocol(protocol: &str) -> bool {
    matches!(protocol, "http" | "https" | "grpc" | "grpcs")
}

/// Whether a replica receives new requests. Admin recomputes it in the transaction of every
/// change that can affect it; the proxy compiles only `current` replicas.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplicaStatus {
    /// Runs the current version with its stored rules.
    Current,
    /// Runs a lower version with that version's stored rules.
    Outdated,
    /// Its rules differ from the rules stored for its version, or its version was
    /// rejected or withdrawn.
    Conflict,
}

impl ReplicaStatus {
    pub const ALL: [ReplicaStatus; 3] = [Self::Current, Self::Outdated, Self::Conflict];

    /// The stored and reported name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Current => "current",
            Self::Outdated => "outdated",
            Self::Conflict => "conflict",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|status| status.as_str() == value)
    }
}

/// The complete desired state for one replica in a service.
pub struct ReplicaRegistration<'a> {
    /// The client-chosen replica ID. Admin validates its format before calling the store.
    pub id: &'a str,
    pub address: ReplicaAddress,
    pub weight: i32,
    /// Replica group names; [`rebuild_memberships`] joins them to the current groups.
    pub groups: &'a [String],
    /// The service version the replica runs, in its stored form.
    pub version: &'a str,
    /// The hash of the rules the replica registered with.
    pub rules_hash: &'a str,
    pub readiness_path: Option<&'a str>,
}

/// Identity of the exact registered target that was probed. A destination or version
/// change invalidates the old observation even before the next probe completes.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ReadinessProbe {
    pub service_id: String,
    pub replica_id: String,
    pub version: String,
    pub url: String,
    pub ip: Option<IpAddr>,
    pub path: String,
}

impl ReadinessProbe {
    pub fn of(replica: &replicas::Model) -> Option<Self> {
        Some(Self {
            path: replica.readiness_path.clone()?,
            service_id: replica.service_id.clone(),
            replica_id: replica.id.clone(),
            version: replica.version.clone(),
            url: replica.url.clone(),
            ip: replica.ip.map(|network| network.ip()),
        })
    }
}

/// Creates or replaces the replica's address, weight, groups, version and rules hash.
///
/// Leaves memberships to [`rebuild_memberships`] and the status to the caller, which
/// recomputes it in the same transaction; a new row starts as `current`.
pub async fn register(
    db: &impl ConnectionTrait,
    service_id: &str,
    registration: ReplicaRegistration<'_>,
) -> Result<(), DbErr> {
    use replicas::Column;
    replicas::Entity::insert(replicas::ActiveModel {
        service_id: Set(service_id.to_owned()),
        id: Set(registration.id.to_owned()),
        ip: Set(registration.address.ip.map(Into::into)),
        url: Set(registration.address.url.into()),
        weight: Set(registration.weight),
        version: Set(registration.version.to_owned()),
        groups: Set(registration.groups.to_vec()),
        rules_hash: Set(registration.rules_hash.to_owned()),
        status: NotSet,
        readiness_path: Set(registration.readiness_path.map(str::to_owned)),
    })
    .on_conflict(
        OnConflict::columns([Column::ServiceId, Column::Id])
            .update_columns([
                Column::Ip,
                Column::Url,
                Column::Weight,
                Column::Version,
                Column::Groups,
                Column::RulesHash,
                Column::ReadinessPath,
            ])
            .to_owned(),
    )
    .exec_without_returning(db)
    .await?;
    Ok(())
}

/// Recreates memberships from replica group names: each replica joins every group of the
/// service, on any route, whose name it lists. Covers one replica, or every replica of
/// the service. Names that no current group has are ignored, and status is not
/// considered; the proxy skips replicas that are not `current`.
pub async fn rebuild_memberships(
    db: &impl ConnectionTrait,
    service_id: &str,
    replica: Option<&str>,
) -> Result<(), DbErr> {
    use replica_group_memberships::Column as Membership;
    let mut removed = replica_group_memberships::Entity::delete_many()
        .filter(Membership::ServiceId.eq(service_id));
    if let Some(replica) = replica {
        removed = removed.filter(Membership::ReplicaId.eq(replica));
    }
    removed.exec(db).await?;

    let mut members = Query::select()
        .column((replicas::Entity, replicas::Column::ServiceId))
        .column((replicas::Entity, replicas::Column::Id))
        .column((replica_groups::Entity, replica_groups::Column::Id))
        .from(replicas::Entity)
        .inner_join(
            replica_groups::Entity,
            Expr::col((replica_groups::Entity, replica_groups::Column::ServiceId))
                .equals((replicas::Entity, replicas::Column::ServiceId))
                .and(
                    Expr::col((replica_groups::Entity, replica_groups::Column::Name)).eq(
                        PgFunc::any(Expr::col((replicas::Entity, replicas::Column::Groups))),
                    ),
                ),
        )
        .and_where(Expr::col((replicas::Entity, replicas::Column::ServiceId)).eq(service_id))
        .to_owned();
    if let Some(replica) = replica {
        members.and_where(Expr::col((replicas::Entity, replicas::Column::Id)).eq(replica));
    }
    let insert = Query::insert()
        .into_table(replica_group_memberships::Entity)
        .columns([
            Membership::ServiceId,
            Membership::ReplicaId,
            Membership::ReplicaGroupId,
        ])
        .select_from(members)
        .map_err(|error| DbErr::Custom(error.to_string()))?
        .to_owned();
    db.execute(&insert).await?;
    Ok(())
}

/// Removes one replica and its group memberships, returning whether it existed.
pub async fn delete(db: &impl ConnectionTrait, service_id: &str, id: &str) -> Result<bool, DbErr> {
    let result = replicas::Entity::delete_by_id((service_id.to_owned(), id.to_owned()))
        .exec(db)
        .await?;
    Ok(result.rows_affected != 0)
}

/// Removes the replica ID's registrations from the given services, which the caller has
/// locked, and returns how many were removed. Memberships cascade.
pub async fn deregister(
    db: &impl ConnectionTrait,
    id: &str,
    service_ids: &[String],
) -> Result<u64, DbErr> {
    if service_ids.is_empty() {
        return Ok(0);
    }
    let result = replicas::Entity::delete_many()
        .filter(replicas::Column::Id.eq(id))
        .filter(replicas::Column::ServiceId.is_in(service_ids))
        .exec(db)
        .await?;
    Ok(result.rows_affected)
}
