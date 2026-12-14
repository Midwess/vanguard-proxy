use sea_orm::TransactionTrait;
use std::{env, error::Error, time::Duration};
use vanguard_config::DatabaseConfig;
use vanguard_postgres::{connect, revision};

#[tokio::test]
#[ignore = "requires a dedicated migrated PostgreSQL test database; set DATABASE_URL"]
async fn revision_notifies_only_after_commit() -> Result<(), Box<dyn Error>> {
    env::var("DATABASE_URL")?;
    let db = connect(&DatabaseConfig::from_env()?).await?;
    let mut listener = revision::listen(&db).await?;
    let initial = revision::current(&db).await?;

    let tx = db.begin().await?;
    assert_eq!(revision::advance(&tx).await?, initial + 1);
    tx.rollback().await?;
    assert_eq!(revision::current(&db).await?, initial);

    let tx = db.begin().await?;
    let updated = revision::advance(&tx).await?;
    tx.commit().await?;
    let notice = tokio::time::timeout(Duration::from_secs(2), listener.recv()).await??;
    assert_eq!(notice.payload().parse::<i64>()?, updated);
    assert_eq!(revision::current(&db).await?, updated);
    assert!(
        tokio::time::timeout(Duration::from_millis(50), listener.recv())
            .await
            .is_err()
    );
    Ok(())
}
