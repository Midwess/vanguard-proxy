use sea_orm::{ColumnTrait, EntityTrait, PaginatorTrait, QueryFilter, Set, TransactionTrait};
use std::{env, error::Error, num::NonZeroU16};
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
        ReplicaAddress::from_registration(ip, None, Some("http://orders.internal"), None, None),
        Err(ReplicaAddressError::UrlRequiresOptOut)
    ));
    assert!(matches!(
        ReplicaAddress::from_registration(ip, Some(false), None, None, None),
        Err(ReplicaAddressError::MissingUrl)
    ));
    assert!(matches!(
        ReplicaAddress::from_registration(ip, None, None, None, None),
        Err(ReplicaAddressError::MissingPort)
    ));
    assert!(matches!(
        ReplicaAddress::from_registration(
            ip,
            Some(false),
            Some("http://orders.internal"),
            NonZeroU16::new(8080),
            None
        ),
        Err(ReplicaAddressError::PortRequiresIp)
    ));
    Ok(())
}

/// A registered version and rules hash; these tests only exercise destinations and groups.
const VERSION: &str = "1.0.0";
const RULES_HASH: &str = "e758dcf626b54957159334553be83fb55b77eb3f12d7a48362c2a252c6d6f627";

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

    let id = "web-7f9c4:0";
    let first = "192.0.2.10".parse()?;
    let second = "192.0.2.11".parse()?;
    for (ip, port, groups) in [
        (
            first,
            3000,
            vec!["preferred".to_owned(), "backup".to_owned()],
        ),
        (second, 3001, vec!["backup".to_owned()]),
    ] {
        replicas::register(
            &tx,
            &service_id,
            ReplicaRegistration {
                readiness_path: None,
                id,
                address: ReplicaAddress::from_registration(
                    ip,
                    None,
                    None,
                    NonZeroU16::new(port),
                    None,
                )?,
                weight: 1,
                groups: &groups,
                version: VERSION,
                rules_hash: RULES_HASH,
            },
        )
        .await?;
        replicas::rebuild_memberships(&tx, &service_id, Some(id)).await?;
    }

    let pk = (service_id.clone(), id.to_owned());
    let replica = Entity::find_by_id(pk.clone())
        .one(&tx)
        .await?
        .expect("registered replica");
    assert_eq!(replica.ip.map(|ip| ip.ip()), Some(second));
    assert_eq!(replica.url, "http://192.0.2.11:3001/");
    assert_eq!(replica.groups, ["backup"]);
    assert_eq!(replica.version, VERSION);
    assert_eq!(replica.rules_hash, RULES_HASH);
    assert_eq!(replica.status, "current");
    assert!(
        replica_group_memberships::Entity::find_by_id((
            service_id.clone(),
            id.to_owned(),
            backup.clone()
        ))
        .one(&tx)
        .await?
        .is_some()
    );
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
            id.to_owned(),
            preferred.clone()
        ))
        .one(&tx)
        .await?
        .is_none()
    );

    // A name no current group has joins nothing, and is kept for a later version.
    let url = "https://replica.internal:8443/";
    let groups = ["missing".to_owned(), "backup".to_owned()];
    replicas::register(
        &tx,
        &service_id,
        ReplicaRegistration {
            readiness_path: None,
            id,
            address: ReplicaAddress::from_registration(second, Some(false), Some(url), None, None)?,
            weight: 1,
            groups: &groups,
            version: VERSION,
            rules_hash: RULES_HASH,
        },
    )
    .await?;
    replicas::rebuild_memberships(&tx, &service_id, Some(id)).await?;
    let replica = Entity::find_by_id(pk)
        .one(&tx)
        .await?
        .expect("updated replica");
    assert!(replica.ip.is_none());
    assert_eq!(replica.url, url);
    assert_eq!(replica.groups, groups);
    assert_eq!(
        replica_group_memberships::Entity::find()
            .filter(replica_group_memberships::Column::ServiceId.eq(&service_id))
            .count(&tx)
            .await?,
        1
    );

    assert!(replicas::delete(&tx, &service_id, id).await?);
    assert!(!replicas::delete(&tx, &service_id, id).await?);
    assert!(
        replica_group_memberships::Entity::find_by_id((service_id.clone(), id.to_owned(), backup))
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

async fn insert_service(tx: &impl sea_orm::ConnectionTrait) -> Result<String, Box<dyn Error>> {
    let service_id = new_id();
    services::Entity::insert(services::ActiveModel {
        id: Set(service_id.clone()),
        name: Set(service_id.clone()),
        ..Default::default()
    })
    .exec(tx)
    .await?;
    Ok(service_id)
}

/// Adds route `checkout` with replica group `primary`, and returns the group's ID.
async fn insert_group(
    tx: &impl sea_orm::ConnectionTrait,
    service_id: &str,
) -> Result<String, Box<dyn Error>> {
    let route_id = new_id();
    routes::Entity::insert(routes::ActiveModel {
        id: Set(route_id.clone()),
        service_id: Set(service_id.to_owned()),
        name: Set("checkout".to_owned()),
        ..Default::default()
    })
    .exec(tx)
    .await?;
    let group_id = new_id();
    replica_groups::Entity::insert(replica_groups::ActiveModel {
        id: Set(group_id.clone()),
        service_id: Set(service_id.to_owned()),
        route_id: Set(route_id),
        name: Set("primary".to_owned()),
        priority: Set(0),
    })
    .exec(tx)
    .await?;
    Ok(group_id)
}

/// Registers `id` in groups `groups` and joins it to the groups with those names.
async fn register_at(
    tx: &impl sea_orm::ConnectionTrait,
    service_id: &str,
    id: &str,
    groups: &[String],
) -> Result<(), Box<dyn Error>> {
    replicas::register(
        tx,
        service_id,
        ReplicaRegistration {
            readiness_path: None,
            id,
            address: ReplicaAddress::from_registration(
                "192.0.2.10".parse()?,
                None,
                None,
                NonZeroU16::new(8080),
                None,
            )?,
            weight: 1,
            groups,
            version: VERSION,
            rules_hash: RULES_HASH,
        },
    )
    .await?;
    replicas::rebuild_memberships(tx, service_id, Some(id)).await?;
    Ok(())
}

fn primary() -> Vec<String> {
    vec!["primary".to_owned()]
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn stores_the_longest_replica_id_unchanged() -> Result<(), Box<dyn Error>> {
    use vanguard_postgres::models::replicas::Entity;

    env::var("DATABASE_URL")?;
    let db = connect(&DatabaseConfig::from_env()?).await?;
    let tx = db.begin().await?;
    let service_id = insert_service(&tx).await?;
    let group_id = insert_group(&tx, &service_id).await?;
    let id = format!("pod.{}:0", "a".repeat(122));
    assert_eq!(id.len(), 128);

    register_at(&tx, &service_id, &id, &primary()).await?;

    let replica = Entity::find_by_id((service_id.clone(), id.clone()))
        .one(&tx)
        .await?
        .expect("registered replica");
    assert_eq!(replica.id, id);
    let membership =
        replica_group_memberships::Entity::find_by_id((service_id, id.clone(), group_id))
            .one(&tx)
            .await?
            .expect("membership");
    assert_eq!(membership.replica_id, id);
    tx.rollback().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn deregister_removes_one_replica_id_from_the_given_services() -> Result<(), Box<dyn Error>> {
    use vanguard_postgres::models::replicas::{Column, Entity};

    env::var("DATABASE_URL")?;
    let db = connect(&DatabaseConfig::from_env()?).await?;
    let tx = db.begin().await?;
    let orders = insert_service(&tx).await?;
    let billing = insert_service(&tx).await?;
    let audit = insert_service(&tx).await?;
    let orders_group = insert_group(&tx, &orders).await?;
    insert_group(&tx, &billing).await?;
    let instance = "web-7f9c4:0";
    let other = "web-1b2c3:0";
    register_at(&tx, &orders, instance, &primary()).await?;
    register_at(&tx, &billing, instance, &primary()).await?;
    register_at(&tx, &orders, other, &primary()).await?;
    register_at(&tx, &audit, instance, &[]).await?;

    let removed = replicas::deregister(&tx, instance, &[orders.clone(), billing.clone()]).await?;
    assert_eq!(removed, 2);

    for service in [&orders, &billing] {
        assert!(
            Entity::find_by_id((service.clone(), instance.to_owned()))
                .one(&tx)
                .await?
                .is_none()
        );
    }
    assert_eq!(
        replica_group_memberships::Entity::find()
            .filter(replica_group_memberships::Column::ReplicaId.eq(instance))
            .filter(replica_group_memberships::Column::ServiceId.is_in([&orders, &billing]))
            .count(&tx)
            .await?,
        0
    );
    // Another instance in a deregistered service, and a service outside the given set, stay.
    assert!(
        replica_group_memberships::Entity::find_by_id((
            orders.clone(),
            other.to_owned(),
            orders_group
        ))
        .one(&tx)
        .await?
        .is_some()
    );
    assert!(
        Entity::find_by_id((audit.clone(), instance.to_owned()))
            .one(&tx)
            .await?
            .is_some()
    );
    assert_eq!(
        services::Entity::find()
            .filter(services::Column::Id.is_in([&orders, &billing, &audit]))
            .count(&tx)
            .await?,
        3
    );
    assert_eq!(
        Entity::find()
            .filter(Column::ServiceId.eq(&orders))
            .count(&tx)
            .await?,
        1
    );

    assert_eq!(
        replicas::deregister(&tx, instance, &[orders, billing]).await?,
        0
    );
    tx.rollback().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn middleware_bindings_are_gone_after_the_migration() -> Result<(), Box<dyn Error>> {
    use sea_orm_migration::{MigratorTrait, SchemaManager};
    use vanguard_postgres::migrations::Migrator;

    env::var("DATABASE_URL")?;
    let db = connect(&DatabaseConfig::from_env()?).await?;
    let applied: Vec<String> = Migrator::get_applied_migrations(&db)
        .await?
        .iter()
        .map(|migration| migration.name().to_owned())
        .collect();
    assert!(
        applied.contains(&"m20261216_000003_drop_middleware_bindings".to_owned()),
        "{applied:?}"
    );
    assert!(
        !SchemaManager::new(&db)
            .has_table("middleware_bindings")
            .await?
    );
    Ok(())
}
