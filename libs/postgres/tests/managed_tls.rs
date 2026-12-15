use chrono::{TimeDelta, Utc};
use serde_json::json;
use std::{env, error::Error, time::Duration};
use vanguard_config::DatabaseConfig;
use vanguard_postgres::{
    DatabaseConnection, connect,
    managed_tls::{self, IssuedCertificate, RenewalRequest},
    new_id, revision,
};

type TestResult = Result<(), Box<dyn Error>>;

/// `reconcile` retires every unlisted domain, so these tests take turns.
static TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn database() -> Result<DatabaseConnection, Box<dyn Error>> {
    env::var("DATABASE_URL")?;
    Ok(connect(&DatabaseConfig::from_env()?).await?)
}

fn domain() -> String {
    format!("t{}.example.com", new_id().to_lowercase())
}

/// A certificate `age_days` old with a `lifetime_days` validity period.
fn certificate(domain: &str, age_days: i64, lifetime_days: i64) -> IssuedCertificate {
    let not_before = Utc::now().fixed_offset() - TimeDelta::days(age_days);
    IssuedCertificate {
        names: vec![domain.to_owned(), format!("*.{domain}")],
        chain_pem: "chain".into(),
        key_pem: "key".into(),
        not_before,
        not_after: not_before + TimeDelta::days(lifetime_days),
    }
}

async fn status_of(
    db: &DatabaseConnection,
    domain: &str,
) -> Result<managed_tls::DomainStatus, Box<dyn Error>> {
    Ok(managed_tls::status(db)
        .await?
        .into_iter()
        .find(|status| status.domain == domain)
        .ok_or("domain not found")?)
}

#[test]
fn renewal_falls_due_at_two_thirds_of_the_lifetime() {
    let now = Utc::now().fixed_offset();
    let d = "example.com";
    // 90-day certificates: due after day 60.
    assert!(certificate(d, 59, 90).renew_at() > now);
    assert!(certificate(d, 61, 90).renew_at() < now);
    let lifetime = |days| {
        let certificate = certificate(d, 0, days);
        certificate.renew_at() - certificate.not_before
    };
    assert_eq!(lifetime(90), TimeDelta::days(60));
    assert_eq!(lifetime(64), TimeDelta::days(42) + TimeDelta::hours(16));
    assert_eq!(lifetime(45), TimeDelta::days(30));
}

#[test]
fn failed_attempts_back_off_from_one_hour_to_twelve() {
    let hours = |failures| managed_tls::backoff(failures).as_secs() / 3600;
    assert_eq!([hours(1), hours(2), hours(3), hours(4)], [1, 2, 4, 8]);
    assert_eq!(hours(5), 12);
    assert_eq!(hours(40), 12);
    assert_eq!(hours(0), 1);
}

#[tokio::test]
#[ignore = "requires a dedicated migrated PostgreSQL test database; set DATABASE_URL"]
async fn reconcile_adds_retires_and_relists_domains() -> TestResult {
    let _turn = TURN.lock().await;
    let db = database().await?;
    let (a, b) = (domain(), domain());
    managed_tls::reconcile(&db, &[a.clone(), b.clone()]).await?;
    let added = status_of(&db, &a).await?;
    assert!(added.listed);
    assert_eq!(added.status, "pending");
    assert_eq!(added.not_after, None);

    assert!(managed_tls::reconcile(&db, std::slice::from_ref(&b)).await? >= 1);
    assert!(!status_of(&db, &a).await?.listed, "unlisted domains retire");
    assert!(status_of(&db, &b).await?.listed);

    managed_tls::reconcile(&db, &[a.clone(), b.clone()]).await?;
    assert!(
        status_of(&db, &a).await?.listed,
        "listing again restores it"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires a dedicated migrated PostgreSQL test database; set DATABASE_URL"]
async fn issuance_holds_a_lease_and_schedules_the_renewal() -> TestResult {
    let _turn = TURN.lock().await;
    let db = database().await?;
    let a = domain();
    managed_tls::reconcile(&db, std::slice::from_ref(&a)).await?;
    assert!(
        managed_tls::due(&db).await?.contains(&a),
        "a new domain is due"
    );

    assert!(managed_tls::claim(&db, &a).await?);
    assert!(
        !managed_tls::claim(&db, &a).await?,
        "a held lease cannot be claimed"
    );
    assert!(!managed_tls::due(&db).await?.contains(&a));
    assert!(status_of(&db, &a).await?.issuing);

    let before = revision::current(&db).await?;
    let revision = managed_tls::record_issued(&db, &a, &certificate(&a, 0, 90)).await?;
    assert_eq!(
        revision,
        before + 1,
        "storing a certificate advances the revision"
    );
    let issued = status_of(&db, &a).await?;
    assert_eq!(issued.status, "issued");
    assert!(!issued.issuing, "the lease is released");
    assert!(issued.not_after.is_some());
    assert!(
        !managed_tls::due(&db).await?.contains(&a),
        "not due for 60 days"
    );
    let current = managed_tls::current_certificates(&db).await?;
    let stored = current.iter().find(|row| row.domain == a).expect("served");
    assert_eq!(stored.names, [a.clone(), format!("*.{a}")]);

    // A renewal replaces the certificate in place.
    let renewed = certificate(&a, 0, 64);
    managed_tls::record_issued(&db, &a, &renewed).await?;
    let current = managed_tls::current_certificates(&db).await?;
    let rows: Vec<_> = current.iter().filter(|row| row.domain == a).collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].not_after, renewed.not_after);
    Ok(())
}

#[tokio::test]
#[ignore = "requires a dedicated migrated PostgreSQL test database; set DATABASE_URL"]
async fn failures_release_the_lease_and_back_off() -> TestResult {
    let _turn = TURN.lock().await;
    let db = database().await?;
    let a = domain();
    managed_tls::reconcile(&db, std::slice::from_ref(&a)).await?;
    assert!(managed_tls::claim(&db, &a).await?);
    let backoff = managed_tls::record_failed(&db, &a, "zone not found in Cloudflare").await?;
    assert_eq!(backoff, Duration::from_secs(3600));
    let failed = status_of(&db, &a).await?;
    assert_eq!(failed.status, "failed");
    assert_eq!(failed.failures, 1);
    assert_eq!(
        failed.last_error.as_deref(),
        Some("zone not found in Cloudflare")
    );
    assert!(!failed.issuing);
    assert!(
        !managed_tls::due(&db).await?.contains(&a),
        "waits for the back-off"
    );
    assert!(managed_tls::claim(&db, &a).await?, "the lease was released");
    let backoff = managed_tls::record_failed(&db, &a, &"x".repeat(5000)).await?;
    assert_eq!(backoff, Duration::from_secs(7200));
    assert_eq!(status_of(&db, &a).await?.last_error.unwrap().len(), 1000);
    Ok(())
}

#[tokio::test]
#[ignore = "requires a dedicated migrated PostgreSQL test database; set DATABASE_URL"]
async fn renewal_requests_skip_running_and_unlisted_domains() -> TestResult {
    let _turn = TURN.lock().await;
    let db = database().await?;
    let (a, b) = (domain(), domain());
    managed_tls::reconcile(&db, &[a.clone(), b.clone()]).await?;
    managed_tls::record_issued(&db, &a, &certificate(&a, 0, 90)).await?;
    managed_tls::record_issued(&db, &b, &certificate(&b, 0, 90)).await?;
    assert!(managed_tls::claim(&db, &a).await?);

    let mut everything = managed_tls::request_renewal(&db, None).await?.unwrap();
    everything.accepted.sort();
    assert_eq!(
        everything,
        RenewalRequest {
            accepted: vec![b.clone()],
            running: vec![a.clone()],
        }
    );
    assert!(
        managed_tls::due(&db).await?.contains(&b),
        "requested renewals are due at once"
    );
    assert!(status_of(&db, &b).await?.renew_requested);

    let one = managed_tls::request_renewal(&db, Some(&a)).await?.unwrap();
    assert_eq!(one.running, std::slice::from_ref(&a));
    assert!(
        managed_tls::request_renewal(&db, Some("unlisted.example.com"))
            .await?
            .is_none()
    );

    // Success clears the request.
    managed_tls::record_issued(&db, &b, &certificate(&b, 0, 90)).await?;
    assert!(!status_of(&db, &b).await?.renew_requested);
    Ok(())
}

#[tokio::test]
#[ignore = "requires a dedicated migrated PostgreSQL test database; set DATABASE_URL"]
async fn retired_domains_keep_valid_certificates_until_they_expire() -> TestResult {
    let _turn = TURN.lock().await;
    let db = database().await?;
    let (valid, expired, still_listed) = (domain(), domain(), domain());
    managed_tls::reconcile(&db, &[valid.clone(), expired.clone(), still_listed.clone()]).await?;
    managed_tls::record_issued(&db, &valid, &certificate(&valid, 0, 90)).await?;
    managed_tls::record_issued(&db, &expired, &certificate(&expired, 100, 90)).await?;
    managed_tls::reconcile(&db, std::slice::from_ref(&still_listed)).await?;

    assert!(managed_tls::purge_retired(&db).await? >= 1);
    let remaining: Vec<String> = managed_tls::status(&db)
        .await?
        .into_iter()
        .map(|status| status.domain)
        .collect();
    assert!(remaining.contains(&valid), "still served until it expires");
    assert!(!remaining.contains(&expired));
    assert!(remaining.contains(&still_listed));
    let served: Vec<String> = managed_tls::current_certificates(&db)
        .await?
        .into_iter()
        .map(|row| row.domain)
        .collect();
    assert!(served.contains(&valid));
    assert!(
        !served.contains(&expired),
        "expired certificates are not served"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires a dedicated migrated PostgreSQL test database; set DATABASE_URL"]
async fn the_first_stored_account_wins() -> TestResult {
    let db = database().await?;
    let directory = format!("https://acme.test/{}/directory", new_id());
    assert_eq!(managed_tls::account(&db, &directory).await?, None);
    let first =
        managed_tls::save_account(&db, &directory, Some("ops@example.com"), json!({"n": 1}))
            .await?;
    assert_eq!(first, json!({"n": 1}));
    let second = managed_tls::save_account(&db, &directory, None, json!({"n": 2})).await?;
    assert_eq!(
        second,
        json!({"n": 1}),
        "a concurrent admin reuses the stored account"
    );
    assert_eq!(
        managed_tls::account(&db, &directory).await?,
        Some(json!({"n": 1}))
    );
    Ok(())
}
