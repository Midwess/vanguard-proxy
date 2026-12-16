//! Persistence for service-scoped replica registration.

use crate::models::{replica_group_memberships, replicas};
use sea_orm::sea_query::OnConflict;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DbErr, EntityTrait, QueryFilter, Set, TransactionSession,
    TransactionTrait,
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

/// The complete desired state for one replica in a service.
pub struct ReplicaRegistration<'a> {
    /// The client-chosen replica ID. Admin validates its format before calling the store.
    pub id: &'a str,
    pub address: ReplicaAddress,
    pub weight: i32,
    pub group_ids: &'a [String],
}

/// Replaces the address, weight, and memberships for this service and replica ID.
pub async fn register(
    db: &impl TransactionTrait,
    service_id: &str,
    registration: ReplicaRegistration<'_>,
) -> Result<(), DbErr> {
    let id = registration.id;
    let tx = db.begin().await?;
    replicas::Entity::insert(replicas::ActiveModel {
        service_id: Set(service_id.to_owned()),
        id: Set(id.to_owned()),
        ip: Set(registration.address.ip.map(Into::into)),
        url: Set(registration.address.url.into()),
        weight: Set(registration.weight),
    })
    .on_conflict(
        OnConflict::columns([replicas::Column::ServiceId, replicas::Column::Id])
            .update_columns([
                replicas::Column::Ip,
                replicas::Column::Url,
                replicas::Column::Weight,
            ])
            .to_owned(),
    )
    .exec_without_returning(&tx)
    .await?;

    replica_group_memberships::Entity::delete_many()
        .filter(replica_group_memberships::Column::ServiceId.eq(service_id))
        .filter(replica_group_memberships::Column::ReplicaId.eq(id))
        .exec(&tx)
        .await?;
    if !registration.group_ids.is_empty() {
        let memberships =
            registration
                .group_ids
                .iter()
                .map(|group_id| replica_group_memberships::ActiveModel {
                    service_id: Set(service_id.to_owned()),
                    replica_id: Set(id.to_owned()),
                    replica_group_id: Set(group_id.clone()),
                });
        replica_group_memberships::Entity::insert_many(memberships)
            .exec_without_returning(&tx)
            .await?;
    }

    tx.commit().await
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
