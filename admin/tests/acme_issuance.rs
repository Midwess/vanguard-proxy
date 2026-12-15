//! Issuance end to end against Pebble, Let's Encrypt's test ACME server, with DNS-01
//! records published through the fake Cloudflare API into pebble-challtestsrv.
//! Needs `mocker compose up -d challtestsrv pebble` and a migrated test database.

mod support;

use std::{path::PathBuf, time::Duration};
use support::cloudflare::{FakeCloudflare, TOKEN};
use vanguard_admin::acme::{Cloudflare, Issuer, connector};
use vanguard_config::{DatabaseConfig, ManagedTlsConfig};
use vanguard_postgres::{managed_tls, new_id};
use x509_parser::{extensions::GeneralName, pem::parse_x509_pem};

const PEBBLE: &str = "https://localhost:14000/dir";
const CHALLTESTSRV: &str = "http://127.0.0.1:8055";

fn pebble_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/pebble.minica.pem")
}

/// The DNS names in the leaf certificate's subject alternative names.
fn names(chain_pem: &str) -> Vec<String> {
    let (_, pem) = parse_x509_pem(chain_pem.as_bytes()).unwrap();
    let leaf = pem.parse_x509().unwrap();
    let mut names: Vec<String> = leaf
        .subject_alternative_name()
        .unwrap()
        .unwrap()
        .value
        .general_names
        .iter()
        .filter_map(|name| match name {
            GeneralName::DNSName(name) => Some((*name).to_owned()),
            _ => None,
        })
        .collect();
    names.sort();
    names
}

#[tokio::test]
#[ignore = "requires Pebble, challtestsrv, and a migrated PostgreSQL test database"]
async fn issues_and_renews_a_domain_and_its_wildcard() -> Result<(), Box<dyn std::error::Error>> {
    std::env::var("DATABASE_URL")?;
    let db = vanguard_postgres::connect(&DatabaseConfig::from_env()?).await?;
    let domain = format!("t{}.example.com", new_id().to_lowercase());
    // A directory URL per test run keeps the stored account to this test.
    let directory = format!("{PEBBLE}?run={}", new_id());
    let config = ManagedTlsConfig {
        domains: vec![domain.clone()],
        cloudflare_token: TOKEN.to_owned(),
        email: None,
        directory: directory.clone(),
        ca_bundle: Some(pebble_root()),
    };
    let https = connector(config.ca_bundle.as_deref())?;
    let fake = FakeCloudflare::start(&["example.com"], Some(CHALLTESTSRV)).await;
    let cloudflare = Cloudflare::new(https.clone(), &fake.url, TOKEN.to_owned());

    let issuer = Issuer::connect(&db, &config, https.clone(), cloudflare.clone())
        .await?
        .with_propagation(Duration::ZERO);
    let account = managed_tls::account(&db, &directory)
        .await?
        .expect("stored");

    let first = issuer.issue(&domain).await?;
    assert_eq!(first.names, [domain.clone(), format!("*.{domain}")]);
    let mut expected = vec![domain.clone(), format!("*.{domain}")];
    expected.sort();
    assert_eq!(
        names(&first.chain_pem),
        expected,
        "the leaf covers both names"
    );
    assert!(first.key_pem.contains("PRIVATE KEY"));
    assert!(first.not_after > first.not_before);
    assert!(fake.records().is_empty(), "challenge records are deleted");
    assert_eq!(
        fake.state.created.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "one record per authorization: the domain and its wildcard"
    );

    // A restarted admin reuses the stored account, and a renewal issues a new key.
    let restarted = Issuer::connect(&db, &config, https, cloudflare)
        .await?
        .with_propagation(Duration::ZERO);
    assert_eq!(managed_tls::account(&db, &directory).await?, Some(account));
    let renewed = restarted.issue(&domain).await?;
    assert_ne!(renewed.key_pem, first.key_pem);
    assert_ne!(renewed.chain_pem, first.chain_pem);
    assert!(fake.records().is_empty());
    Ok(())
}

#[tokio::test]
#[ignore = "requires Pebble, challtestsrv, and a migrated PostgreSQL test database"]
async fn a_domain_outside_cloudflare_fails_without_ordering()
-> Result<(), Box<dyn std::error::Error>> {
    std::env::var("DATABASE_URL")?;
    let db = vanguard_postgres::connect(&DatabaseConfig::from_env()?).await?;
    let config = ManagedTlsConfig {
        domains: vec!["example.net".into()],
        cloudflare_token: TOKEN.to_owned(),
        email: None,
        directory: format!("{PEBBLE}?run={}", new_id()),
        ca_bundle: Some(pebble_root()),
    };
    let https = connector(config.ca_bundle.as_deref())?;
    let fake = FakeCloudflare::start(&["example.com"], Some(CHALLTESTSRV)).await;
    let issuer = Issuer::connect(
        &db,
        &config,
        https.clone(),
        Cloudflare::new(https, &fake.url, TOKEN.to_owned()),
    )
    .await?
    .with_propagation(Duration::ZERO);
    let error = issuer.issue("example.net").await.unwrap_err().to_string();
    assert!(
        error.contains("no Cloudflare zone contains example.net"),
        "{error}"
    );
    assert_eq!(
        fake.state.created.load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    Ok(())
}
