//! Managed certificates through a running gateway: a certificate the admin stores in
//! PostgreSQL is served after the revision notification, and a renewal replaces it, with
//! no restart.

use super::testing::{TestCa, connect};
use crate::{Gateway, routing::Reload};
use chrono::{TimeDelta, Utc};
use std::{error::Error, fs, net::SocketAddr, time::Duration};
use tempfile::TempDir;
use tokio::time::Instant;
use vanguard_config::{DatabaseConfig, ProxyConfig, TlsListenerConfig, TlsSettings};
use vanguard_postgres::managed_tls::{self, IssuedCertificate};

fn certificate(
    ca: &TestCa,
    dir: &TempDir,
    file: &str,
    domain: &str,
) -> (IssuedCertificate, Vec<u8>) {
    let names = [domain.to_owned(), format!("*.{domain}")];
    let names_ref: Vec<&str> = names.iter().map(String::as_str).collect();
    let (files, der) = ca.issue(dir.path(), file, &names_ref);
    let not_before = Utc::now().fixed_offset() - TimeDelta::hours(1);
    let issued = IssuedCertificate {
        names: names.to_vec(),
        chain_pem: fs::read_to_string(files.chain).unwrap(),
        key_pem: fs::read_to_string(files.key).unwrap(),
        not_before,
        not_after: not_before + TimeDelta::days(90),
    };
    (issued, der)
}

/// The leaf the gateway serves for `name`, or `None` when the handshake fails.
async fn served(ca: &TestCa, https: SocketAddr, name: &str) -> Option<Vec<u8>> {
    let stream = connect(&ca.client(&[b"http/1.1"]), https, name)
        .await
        .ok()?;
    let certificates = stream.get_ref().1.peer_certificates()?;
    Some(certificates[0].as_ref().to_vec())
}

async fn wait_until_served(ca: &TestCa, https: SocketAddr, name: &str, expected: &[u8]) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if served(ca, https, name).await.as_deref() == Some(expected) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{name} was not served the stored certificate"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
#[ignore = "requires a dedicated migrated PostgreSQL test database; set DATABASE_URL"]
async fn stored_certificates_are_served_and_renewed_without_a_restart() -> Result<(), Box<dyn Error>>
{
    std::env::var("DATABASE_URL")?;
    let database = DatabaseConfig::for_proxy()?;
    let db = vanguard_postgres::connect(&database).await?;
    let domain = format!(
        "t{}.example.com",
        vanguard_postgres::new_id().to_lowercase()
    );
    managed_tls::reconcile(&db, std::slice::from_ref(&domain)).await?;
    let (ca, dir) = (TestCa::new(), TempDir::new()?);

    // HTTPS with no default file: managed certificates are the only ones.
    let gateway = Gateway::bind(&ProxyConfig {
        proxy_addr: ([127, 0, 0, 1], 0).into(),
        admin_addr: None,
        tls: TlsSettings {
            listener: Some(TlsListenerConfig {
                addr: ([127, 0, 0, 1], 0).into(),
                default_certificate: None,
                certificates: Vec::new(),
            }),
            upstream_ca_bundle: None,
        },
        ..ProxyConfig::default()
    })
    .await?;
    let https = gateway.https_addr()?.expect("HTTPS is enabled");
    let (snapshot, reload) = Reload::start(&database).await?;
    let (shutdown, signal) = tokio::sync::oneshot::channel::<()>();
    let serving = gateway.serve(snapshot, Default::default(), Some(reload), async {
        let _ = signal.await;
        Ok(())
    });
    let checks = async {
        let name = format!("api.{domain}");
        assert_eq!(
            served(&ca, https, &name).await,
            None,
            "nothing to serve yet"
        );

        let (first, first_der) = certificate(&ca, &dir, "first", &domain);
        managed_tls::record_issued(&db, &domain, &first)
            .await
            .unwrap();
        wait_until_served(&ca, https, &name, &first_der).await;
        assert_eq!(served(&ca, https, &domain).await, Some(first_der.clone()));
        assert_eq!(
            served(&ca, https, "other.test").await,
            None,
            "no default certificate"
        );

        let (renewed, renewed_der) = certificate(&ca, &dir, "renewed", &domain);
        managed_tls::record_issued(&db, &domain, &renewed)
            .await
            .unwrap();
        wait_until_served(&ca, https, &name, &renewed_der).await;
        let _ = shutdown.send(());
    };
    let (served_result, ()) = tokio::join!(serving, checks);
    served_result?;
    Ok(())
}
