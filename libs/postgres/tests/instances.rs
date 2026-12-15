use sea_orm::{ColumnTrait, DatabaseConnection, EntityTrait, QueryFilter};
use std::{env, error::Error, net::IpAddr, time::Duration};
use vanguard_config::DatabaseConfig;
use vanguard_postgres::{
    connect,
    instances::{self, Registration},
    models::proxy_instances::{Column, Entity},
    new_id,
};

type TestResult = Result<(), Box<dyn Error>>;

async fn database() -> Result<DatabaseConnection, Box<dyn Error>> {
    env::var("DATABASE_URL")?;
    Ok(connect(&DatabaseConfig::from_env()?).await?)
}

/// A registration in a region no other test uses, so tests can run in parallel.
fn registration(region: &str) -> Registration {
    Registration {
        id: new_id(),
        railway_replica_id: Some("replica-1".into()),
        region: region.into(),
        address: "fd12::10".parse::<IpAddr>().unwrap(),
        http_port: 8000,
        https_port: Some(8443),
    }
}

async fn age(db: &DatabaseConnection, id: &str, by: Duration) -> TestResult {
    Entity::update_many()
        .col_expr(Column::HeartbeatAt, instances::ago(by))
        .filter(Column::Id.eq(id))
        .exec(db)
        .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a dedicated migrated PostgreSQL test database; set DATABASE_URL"]
async fn a_heartbeat_registers_a_live_instance_with_its_advertised_address() -> TestResult {
    let db = database().await?;
    let region = format!("test-{}", new_id());
    let instance = registration(&region);
    instances::heartbeat(&db, &instance).await?;
    let live = instances::live(&db, Some(&region)).await?;
    assert_eq!(live.len(), 1);
    let row = &live[0];
    assert_eq!(row.id, instance.id);
    assert_eq!(row.address, "fd12::10");
    assert_eq!((row.http_port, row.https_port), (8000, Some(8443)));
    assert_eq!(row.railway_replica_id.as_deref(), Some("replica-1"));
    instances::deregister(&db, &instance.id).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a dedicated migrated PostgreSQL test database; set DATABASE_URL"]
async fn heartbeats_extend_the_lease_and_keep_the_start_time() -> TestResult {
    let db = database().await?;
    let region = format!("test-{}", new_id());
    let instance = registration(&region);
    instances::heartbeat(&db, &instance).await?;
    let first = instances::live(&db, Some(&region)).await?.remove(0);
    age(&db, &instance.id, Duration::from_secs(10)).await?;
    instances::heartbeat(&db, &instance).await?;
    let second = instances::live(&db, Some(&region)).await?.remove(0);
    assert_eq!(second.started_at, first.started_at);
    assert!(second.heartbeat_at >= first.heartbeat_at);
    instances::deregister(&db, &instance.id).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a dedicated migrated PostgreSQL test database; set DATABASE_URL"]
async fn expired_and_deregistered_instances_are_not_live() -> TestResult {
    let db = database().await?;
    let region = format!("test-{}", new_id());
    let (expired, stopped, running) = (
        registration(&region),
        registration(&region),
        registration(&region),
    );
    for instance in [&expired, &stopped, &running] {
        instances::heartbeat(&db, instance).await?;
    }
    age(&db, &expired.id, instances::LEASE + Duration::from_secs(1)).await?;
    instances::deregister(&db, &stopped.id).await?;
    let live: Vec<String> = instances::live(&db, Some(&region))
        .await?
        .into_iter()
        .map(|row| row.id)
        .collect();
    assert_eq!(live, std::slice::from_ref(&running.id));
    // A heartbeat after the lease expired makes the instance live again.
    instances::heartbeat(&db, &expired).await?;
    assert_eq!(instances::live(&db, Some(&region)).await?.len(), 2);
    for instance in [&expired, &running] {
        instances::deregister(&db, &instance.id).await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires a dedicated migrated PostgreSQL test database; set DATABASE_URL"]
async fn the_region_filter_and_purge_select_the_right_rows() -> TestResult {
    let db = database().await?;
    let (west, east) = (format!("test-{}", new_id()), format!("test-{}", new_id()));
    let (in_west, in_east, abandoned) = (
        registration(&west),
        registration(&east),
        registration(&east),
    );
    for instance in [&in_west, &in_east, &abandoned] {
        instances::heartbeat(&db, instance).await?;
    }
    assert_eq!(instances::live(&db, Some(&west)).await?[0].id, in_west.id);
    let everywhere = instances::live(&db, None).await?;
    assert!(everywhere.iter().any(|row| row.id == in_west.id));
    assert!(everywhere.iter().any(|row| row.id == in_east.id));

    age(&db, &abandoned.id, Duration::from_secs(3600)).await?;
    assert!(instances::purge_expired(&db).await? >= 1);
    let remaining = Entity::find()
        .filter(Column::Region.eq(east.as_str()))
        .all(&db)
        .await?;
    assert_eq!(remaining.len(), 1, "only the abandoned row is purged");
    for instance in [&in_west, &in_east] {
        instances::deregister(&db, &instance.id).await?;
    }
    Ok(())
}
