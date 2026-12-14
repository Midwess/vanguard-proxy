use sea_orm::{ColumnTrait, EntityTrait, PaginatorTrait, QueryFilter, Set, TransactionTrait};
use std::{env, error::Error};
use ulid::Ulid;
use vanguard_config::DatabaseConfig;
use vanguard_postgres::{
    connect,
    models::{
        caller_group_networks, caller_groups, replica_group_memberships, replica_groups, routes,
        services,
    },
    new_id,
    replicas::{self, ReplicaAddress, ReplicaAddressError, ReplicaRegistration},
};

#[test]
fn requires_explicit_opt_out_to_register_a_url() -> Result<(), Box<dyn Error>> {
    let ip = "192.0.2.10".parse()?;
    assert!(matches!(
        ReplicaAddress::from_registration(ip, None, Some("http://orders.internal")),
        Err(ReplicaAddressError::UrlRequiresOptOut)
    ));
    assert!(matches!(
        ReplicaAddress::from_registration(ip, Some(false), None),
        Err(ReplicaAddressError::MissingUrl)
    ));
    Ok(())
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn replica_registration_replaces_the_address_and_memberships() -> Result<(), Box<dyn Error>> {
    use vanguard_postgres::models::replicas::{Column, Entity};

    env::var("DATABASE_URL")?;
    let db = connect(&DatabaseConfig::from_env()?).await?;
    let tx = db.begin().await?;
    let service_id = new_id();
    let caller_group_id = new_id();
    let route_id = new_id();
    let preferred = new_id();
    let backup = new_id();

    services::Entity::insert(services::ActiveModel {
        id: Set(service_id.clone()),
        name: Set(service_id.clone()),
        url: Set("http://orders.internal:3000".to_owned()),
        ..Default::default()
    })
    .exec(&tx)
    .await?;
    caller_groups::Entity::insert(caller_groups::ActiveModel {
        id: Set(caller_group_id.clone()),
        name: Set(caller_group_id.clone()),
    })
    .exec(&tx)
    .await?;
    caller_group_networks::Entity::insert(caller_group_networks::ActiveModel {
        network: Set("10.1.0.0/16".parse()?),
        caller_group_id: Set(caller_group_id.clone()),
    })
    .exec(&tx)
    .await?;
    routes::Entity::insert(routes::ActiveModel {
        id: Set(route_id.clone()),
        service_id: Set(service_id.clone()),
        name: Set("office".to_owned()),
        host: Set(Some("orders.internal".to_owned())),
        caller_group_id: Set(Some(caller_group_id.clone())),
        ..Default::default()
    })
    .exec(&tx)
    .await?;
    for (id, name, priority) in [(&preferred, "preferred", 100), (&backup, "backup", 0)] {
        replica_groups::Entity::insert(replica_groups::ActiveModel {
            id: Set(id.clone()),
            service_id: Set(service_id.clone()),
            route_id: Set(route_id.clone()),
            name: Set(name.to_owned()),
            priority: Set(priority),
        })
        .exec(&tx)
        .await?;
    }

    let id = Ulid::generate();
    let first = "192.0.2.10".parse()?;
    let second = "192.0.2.11".parse()?;
    for (ip, group_ids) in [
        (first, vec![preferred.clone(), backup.clone()]),
        (second, vec![backup.clone()]),
    ] {
        replicas::register(
            &tx,
            &service_id,
            ReplicaRegistration {
                id,
                address: ReplicaAddress::from_registration(ip, None, None)?,
                weight: 1,
                group_ids: &group_ids,
            },
        )
        .await?;
    }

    let pk = (service_id.clone(), id.to_string());
    let replica = Entity::find_by_id(pk.clone())
        .one(&tx)
        .await?
        .expect("registered replica");
    assert_eq!(replica.ip.map(|ip| ip.ip()), Some(second));
    assert_eq!(
        Entity::find()
            .filter(Column::ServiceId.eq(&service_id))
            .count(&tx)
            .await?,
        1
    );
    assert!(
        replica_group_memberships::Entity::find_by_id((
            service_id.clone(),
            id.to_string(),
            preferred.clone()
        ))
        .one(&tx)
        .await?
        .is_none()
    );

    let url = "https://replica.internal:8443/";
    let missing_group = new_id();
    let rejected = replicas::register(
        &tx,
        &service_id,
        ReplicaRegistration {
            id,
            address: ReplicaAddress::from_registration(second, Some(false), Some(url))?,
            weight: 1,
            group_ids: std::slice::from_ref(&missing_group),
        },
    )
    .await;
    assert!(rejected.is_err());
    assert_eq!(
        Entity::find_by_id(pk.clone()).one(&tx).await?,
        Some(replica)
    );

    replicas::register(
        &tx,
        &service_id,
        ReplicaRegistration {
            id,
            address: ReplicaAddress::from_registration(second, Some(false), Some(url))?,
            weight: 1,
            group_ids: std::slice::from_ref(&backup),
        },
    )
    .await?;
    let replica = Entity::find_by_id(pk)
        .one(&tx)
        .await?
        .expect("updated replica");
    assert!(replica.ip.is_none());
    assert_eq!(replica.url.as_deref(), Some(url));

    assert!(replicas::delete(&tx, &service_id, id).await?);
    assert!(!replicas::delete(&tx, &service_id, id).await?);
    assert!(
        replica_group_memberships::Entity::find_by_id((service_id.clone(), id.to_string(), backup))
            .one(&tx)
            .await?
            .is_none()
    );
    assert!(
        replica_groups::Entity::find_by_id(preferred)
            .one(&tx)
            .await?
            .is_some()
    );

    services::Entity::delete_by_id(service_id).exec(&tx).await?;
    assert!(
        routes::Entity::find_by_id(route_id)
            .one(&tx)
            .await?
            .is_none()
    );
    assert!(
        caller_groups::Entity::find_by_id(caller_group_id)
            .one(&tx)
            .await?
            .is_some()
    );
    tx.rollback().await?;
    Ok(())
}
