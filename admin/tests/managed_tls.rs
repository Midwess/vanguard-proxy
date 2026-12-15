//! Managed TLS maintenance and its emergency renewal API, against Pebble with challtestsrv.
//! Needs `mocker compose up -d challtestsrv pebble` (see compose.yaml) and a migrated test
//! database.

mod support;

use hyper::{Method, StatusCode};
use serde_json::Value;
use std::{
    path::PathBuf,
    sync::atomic::Ordering,
    time::{Duration, Instant},
};
use support::{
    REVISION, TestResult,
    cloudflare::{FakeCloudflare, TOKEN},
    with_admin, with_admin_tls,
};
use vanguard_admin::acme::{Maintenance, MaintenanceOptions};
use vanguard_config::{DatabaseConfig, ManagedTlsConfig};
use vanguard_postgres::{DatabaseConnection, managed_tls, new_id, revision};

const PEBBLE: &str = "https://localhost:14000/dir";
const CHALLTESTSRV: &str = "http://127.0.0.1:8055";

fn domain() -> String {
    format!("t{}.example.com", new_id().to_lowercase())
}

fn config(domains: &[&str]) -> ManagedTlsConfig {
    ManagedTlsConfig {
        domains: domains.iter().map(|domain| (*domain).to_owned()).collect(),
        cloudflare_token: TOKEN.to_owned(),
        email: None,
        directory: PEBBLE.to_owned(),
        ca_bundle: Some(
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/pebble.minica.pem"),
        ),
    }
}

fn options(fake: &FakeCloudflare) -> MaintenanceOptions {
    MaintenanceOptions {
        cloudflare_api: fake.url.clone(),
        propagation: Duration::ZERO,
        interval: Duration::from_secs(3600),
    }
}

async fn database() -> DatabaseConnection {
    vanguard_postgres::connect(&DatabaseConfig::from_env().unwrap())
        .await
        .unwrap()
}

async fn status(db: &DatabaseConnection, domain: &str) -> managed_tls::DomainStatus {
    managed_tls::status(db)
        .await
        .unwrap()
        .into_iter()
        .find(|status| status.domain == domain)
        .expect("managed domain")
}

#[tokio::test]
#[ignore = "requires Pebble, challtestsrv, and a migrated PostgreSQL test database"]
async fn passes_issue_due_domains_only_once_and_respect_leases() -> TestResult {
    std::env::var("DATABASE_URL")?;
    let _turn = REVISION.lock().await;
    let db = database().await;
    let (first, second) = (domain(), domain());
    let fake = FakeCloudflare::start(&["example.com"], Some(CHALLTESTSRV)).await;
    let mut maintenance = Maintenance::new(db.clone(), config(&[&first, &second]), options(&fake))?;

    let before = revision::current(&db).await?;
    let mut report = maintenance.pass().await;
    report.issued.sort();
    let mut both = vec![first.clone(), second.clone()];
    both.sort();
    assert_eq!(report.issued, both, "{report:?}");
    assert_eq!(
        revision::current(&db).await?,
        before + 2,
        "each certificate publishes a revision"
    );
    assert_eq!(status(&db, &first).await.status, "issued");
    assert!(status(&db, &first).await.not_after.is_some());

    let orders = fake.state.created.load(Ordering::SeqCst);
    assert_eq!(
        maintenance.pass().await,
        Default::default(),
        "nothing is due"
    );
    assert_eq!(
        fake.state.created.load(Ordering::SeqCst),
        orders,
        "no new order"
    );

    // An emergency request renews at once.
    managed_tls::request_renewal(&db, Some(&first)).await?;
    let report = maintenance.pass().await;
    assert_eq!(
        report.issued,
        std::slice::from_ref(&first),
        "{report:?}: {:?}",
        status(&db, &first).await
    );

    // Another admin holding the lease keeps this one from ordering.
    managed_tls::request_renewal(&db, Some(&second)).await?;
    assert!(managed_tls::claim(&db, &second).await?);
    let orders = fake.state.created.load(Ordering::SeqCst);
    let report = maintenance.pass().await;
    assert!(!report.issued.contains(&second), "{report:?}");
    assert_eq!(
        fake.state.created.load(Ordering::SeqCst),
        orders,
        "no second order"
    );
    assert!(
        status(&db, &second).await.renew_requested,
        "the request waits for the lease"
    );

    // A domain removed from the list stops renewing but keeps its valid certificate.
    let mut shrunk = Maintenance::new(db.clone(), config(&[&first]), options(&fake))?;
    shrunk.pass().await;
    let retired = status(&db, &second).await;
    assert!(!retired.listed);
    assert!(
        managed_tls::current_certificates(&db)
            .await?
            .iter()
            .any(|row| row.domain == second)
    );
    Ok(())
}

async fn wait_for(admin: &support::Admin, domain: &str, done: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (_, body) = admin.call(Method::GET, "/tls/domains", None).await;
        let found = body["data"]
            .as_array()
            .and_then(|rows| rows.iter().find(|row| row["domain"] == domain).cloned());
        if let Some(row) = found
            && done(&row)
        {
            return row;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting on {domain}: {body}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test]
#[ignore = "requires Pebble, challtestsrv, and a migrated PostgreSQL test database"]
async fn the_emergency_api_renews_now_and_refuses_duplicates() -> TestResult {
    let managed = domain();
    let fake = FakeCloudflare::start(&["example.com"], Some(CHALLTESTSRV)).await;
    let db = database().await;
    with_admin_tls(config(&[&managed]), options(&fake), async |admin| {
        // The first pass runs when the admin starts.
        let issued = wait_for(admin, &managed, |row| row["status"] == "issued").await;
        assert!(issued["not_after"].is_string());
        let orders = fake.state.created.load(Ordering::SeqCst);

        let (status, body) = admin
            .call(Method::POST, &format!("/tls/domains/{managed}/renew"), None)
            .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        assert_eq!(body["accepted"][0], managed.as_str());
        // Renewed without waiting for the hourly pass.
        wait_for(admin, &managed, |row| {
            row["renew_requested"] == false && row["issuing"] == false
        })
        .await;
        assert!(
            fake.state.created.load(Ordering::SeqCst) > orders,
            "a new order was placed"
        );

        let (status, _) = admin
            .call(
                Method::POST,
                "/tls/domains/unlisted.example.com/renew",
                None,
            )
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        // While an issuance holds the lease, a second request is refused.
        assert!(managed_tls::claim(&db, &managed).await.unwrap());
        let (status, body) = admin
            .call(Method::POST, &format!("/tls/domains/{managed}/renew"), None)
            .await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        let (status, body) = admin.call(Method::POST, "/tls/renew", None).await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(body["running"][0], managed.as_str());
    })
    .await
}

#[tokio::test]
#[ignore = "requires a migrated PostgreSQL instance; set DATABASE_URL"]
async fn tls_routes_are_absent_when_the_feature_is_off() -> TestResult {
    with_admin(async |admin| {
        let (status, _) = admin.call(Method::GET, "/tls/domains", None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _) = admin.call(Method::POST, "/tls/renew", None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    })
    .await
}
