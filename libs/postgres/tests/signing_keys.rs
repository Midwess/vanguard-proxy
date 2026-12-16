//! The gateway signing key that migration `m20261216_000004` generates, its constraints,
//! and the queries the proxy and admin read it with.

use ring::signature::{Ed25519KeyPair, KeyPair};
use sea_orm::{ActiveValue::NotSet, ColumnTrait, EntityTrait, QueryFilter, Set, TransactionTrait};
use std::{env, error::Error};
use vanguard_config::DatabaseConfig;
use vanguard_postgres::{
    connect,
    models::signing_keys,
    new_id,
    routing::Reader,
    signing_keys::{active, public_keys},
};

type TestResult = Result<(), Box<dyn Error>>;

/// A key row with only public data; `private_key` is not a valid document.
fn key(generation: i32, retired: bool) -> signing_keys::ActiveModel {
    signing_keys::ActiveModel {
        id: Set(new_id()),
        generation: Set(generation),
        algorithm: Set("ed25519".into()),
        public_key: Set(vec![generation as u8; 32]),
        private_key: Set(vec![0; 83]),
        created_at: NotSet,
        retired_at: Set(retired.then(|| chrono::Utc::now().fixed_offset())),
    }
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn the_migration_generates_one_usable_ed25519_key() -> TestResult {
    env::var("DATABASE_URL")?;
    let db = connect(&DatabaseConfig::from_env()?).await?;
    let first = signing_keys::Entity::find()
        .filter(signing_keys::Column::Generation.eq(1))
        .one(&db)
        .await?
        .ok_or("the migration stores generation 1")?;
    assert_eq!(first.algorithm, "ed25519");
    assert_eq!(first.public_key.len(), 32);
    assert_eq!(first.retired_at, None);
    let id: ulid::Ulid = first.id.parse()?;
    assert_eq!(id.to_string(), first.id, "a canonical ULID");
    let key_pair = Ed25519KeyPair::from_pkcs8(&first.private_key)
        .map_err(|error| format!("PKCS#8 v2 document: {error}"))?;
    assert_eq!(key_pair.public_key().as_ref(), first.public_key.as_slice());
    Ok(())
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn a_duplicate_generation_and_an_unknown_algorithm_are_refused() -> TestResult {
    env::var("DATABASE_URL")?;
    let db = connect(&DatabaseConfig::from_env()?).await?;
    let tx = db.begin().await?;
    assert!(
        signing_keys::Entity::insert(key(1, false))
            .exec(&tx)
            .await
            .is_err()
    );
    tx.rollback().await?;

    let tx = db.begin().await?;
    let rsa = signing_keys::ActiveModel {
        algorithm: Set("rsa".into()),
        ..key(1_000_000, false)
    };
    assert!(signing_keys::Entity::insert(rsa).exec(&tx).await.is_err());
    tx.rollback().await?;

    let tx = db.begin().await?;
    assert!(
        signing_keys::Entity::insert(key(0, false))
            .exec(&tx)
            .await
            .is_err()
    );
    tx.rollback().await?;

    let tx = db.begin().await?;
    let not_a_ulid = signing_keys::ActiveModel {
        id: Set("key-1".into()),
        ..key(1_000_001, false)
    };
    assert!(
        signing_keys::Entity::insert(not_a_ulid)
            .exec(&tx)
            .await
            .is_err()
    );
    tx.rollback().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn the_active_key_is_the_highest_generation_not_retired() -> TestResult {
    env::var("DATABASE_URL")?;
    let db = connect(&DatabaseConfig::from_env()?).await?;
    let tx = db.begin().await?;
    let highest = signing_keys::Entity::find()
        .all(&tx)
        .await?
        .iter()
        .map(|row| row.generation)
        .max()
        .unwrap_or(0);
    let (active_generation, retired_generation) = (highest + 1, highest + 2);
    signing_keys::Entity::insert(key(active_generation, false))
        .exec(&tx)
        .await?;
    signing_keys::Entity::insert(key(retired_generation, true))
        .exec(&tx)
        .await?;

    let chosen = active(&tx).await?.ok_or("an active key")?;
    assert_eq!(chosen.generation, active_generation);

    let published = public_keys(&tx).await?;
    let generations: Vec<i32> = published.iter().map(|key| key.generation).collect();
    assert!(generations.contains(&1), "{generations:?}");
    assert!(generations.contains(&active_generation));
    assert!(
        !generations.contains(&retired_generation),
        "retired keys are not published"
    );
    assert!(generations.is_sorted(), "{generations:?}");
    let added = published
        .iter()
        .find(|key| key.generation == active_generation)
        .ok_or("the added key")?;
    assert_eq!(added.algorithm, "ed25519");
    assert_eq!(added.public_key, vec![active_generation as u8; 32]);
    tx.rollback().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn the_snapshot_reads_the_active_key() -> TestResult {
    env::var("DATABASE_URL")?;
    let config = DatabaseConfig::from_env()?;
    let db = connect(&config).await?;
    let expected = active(&db).await?.ok_or("an active key")?;
    let rows = Reader::connect(&config)
        .await?
        .load(None)
        .await?
        .ok_or("a snapshot")?;
    let loaded = rows.signing_key.ok_or("the snapshot carries the key")?;
    assert_eq!(loaded.id, expected.id);
    assert_eq!(loaded.private_key, expected.private_key);
    Ok(())
}
