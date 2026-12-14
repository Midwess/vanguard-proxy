//! Persistence for service-scoped replica registration.

use crate::models::{replica_group_memberships, replicas};
use sea_orm::sea_query::OnConflict;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DbErr, EntityTrait, QueryFilter, Set, TransactionSession,
    TransactionTrait,
};
use std::net::IpAddr;
use ulid::Ulid;
use url::Url;

/// The address to store after validating the replica registration request.
pub struct ReplicaAddress(Address);

enum Address {
    DetectedIp(IpAddr),
    Url(Url),
}

#[derive(Debug, thiserror::Error)]
pub enum ReplicaAddressError {
    #[error("set detect_ip=false to register a URL")]
    UrlRequiresOptOut,
    #[error("url is required when detect_ip is false")]
    MissingUrl,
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
    ) -> Result<Self, ReplicaAddressError> {
        if detect_ip.unwrap_or(true) {
            return if url.is_none() {
                Ok(Self(Address::DetectedIp(observed_ip)))
            } else {
                Err(ReplicaAddressError::UrlRequiresOptOut)
            };
        }

        let url = Url::parse(url.ok_or(ReplicaAddressError::MissingUrl)?)
            .map_err(|_| ReplicaAddressError::InvalidUrl)?;
        if !matches!(url.scheme(), "http" | "https" | "grpc" | "grpcs")
            || url.host().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
        {
            return Err(ReplicaAddressError::InvalidUrl);
        }
        Ok(Self(Address::Url(url)))
    }
}

/// The complete desired state for one replica in a service.
pub struct ReplicaRegistration<'a> {
    pub id: Ulid,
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
    save(db, service_id, registration, false).await
}

/// Inserts a replica and its memberships, rejecting an existing replica ID.
pub async fn create(
    db: &impl TransactionTrait,
    service_id: &str,
    registration: ReplicaRegistration<'_>,
) -> Result<(), DbErr> {
    save(db, service_id, registration, true).await
}

async fn save(
    db: &impl TransactionTrait,
    service_id: &str,
    registration: ReplicaRegistration<'_>,
    create: bool,
) -> Result<(), DbErr> {
    let id = registration.id.to_string();
    let (ip, url) = match registration.address.0 {
        Address::DetectedIp(ip) => (Some(ip.into()), None),
        Address::Url(url) => (None, Some(url.into())),
    };
    let tx = db.begin().await?;
    let mut insert = replicas::Entity::insert(replicas::ActiveModel {
        service_id: Set(service_id.to_owned()),
        id: Set(id.clone()),
        ip: Set(ip),
        url: Set(url),
        weight: Set(registration.weight),
    });
    if !create {
        insert = insert.on_conflict(
            OnConflict::columns([replicas::Column::ServiceId, replicas::Column::Id])
                .update_columns([
                    replicas::Column::Ip,
                    replicas::Column::Url,
                    replicas::Column::Weight,
                ])
                .to_owned(),
        );
    }
    insert.exec_without_returning(&tx).await?;

    replica_group_memberships::Entity::delete_many()
        .filter(replica_group_memberships::Column::ServiceId.eq(service_id))
        .filter(replica_group_memberships::Column::ReplicaId.eq(id.as_str()))
        .exec(&tx)
        .await?;
    if !registration.group_ids.is_empty() {
        let memberships =
            registration
                .group_ids
                .iter()
                .map(|group_id| replica_group_memberships::ActiveModel {
                    service_id: Set(service_id.to_owned()),
                    replica_id: Set(id.clone()),
                    replica_group_id: Set(group_id.clone()),
                });
        replica_group_memberships::Entity::insert_many(memberships)
            .exec_without_returning(&tx)
            .await?;
    }

    tx.commit().await
}

/// Removes one replica and its group memberships, returning whether it existed.
pub async fn delete(db: &impl ConnectionTrait, service_id: &str, id: Ulid) -> Result<bool, DbErr> {
    let result = replicas::Entity::delete_by_id((service_id.to_owned(), id.to_string()))
        .exec(db)
        .await?;
    Ok(result.rows_affected != 0)
}
