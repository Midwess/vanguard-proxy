//! The admin's maintenance of managed certificates. Each pass lists exactly the configured
//! domains, removes retired domains whose certificates expired, warns about certificates
//! close to expiry, and issues every due domain whose lease it can take. Passes run when
//! the admin starts, then hourly (with up to 5 minutes of jitter), and at once when an
//! emergency renewal wakes the loop.

use super::{
    cloudflare::{API, Cloudflare},
    http::{Connector, connector},
    issuer::{IssueError, Issuer},
};
use chrono::Utc;
use std::{io, sync::Arc, time::Duration};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use vanguard_config::ManagedTlsConfig;
use vanguard_postgres::{DatabaseConnection, managed_tls};

const EXPIRY_WARNING_DAYS: i64 = 7;
const MAX_JITTER: Duration = Duration::from_secs(300);

#[derive(Clone, Debug)]
pub struct MaintenanceOptions {
    /// Cloudflare's API base; a fake in tests.
    pub cloudflare_api: String,
    /// The wait for new TXT records to propagate.
    pub propagation: Duration,
    /// The time between passes, before jitter.
    pub interval: Duration,
}

impl Default for MaintenanceOptions {
    fn default() -> Self {
        Self {
            cloudflare_api: API.to_owned(),
            propagation: Issuer::PROPAGATION,
            interval: Duration::from_secs(3600),
        }
    }
}

/// What one pass did, for logs and tests.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct PassReport {
    pub issued: Vec<String>,
    pub failed: Vec<String>,
    /// Due, but another admin claimed the lease first. A domain whose lease was already
    /// held is not due at all.
    pub skipped: Vec<String>,
}

pub struct Maintenance {
    db: DatabaseConnection,
    config: ManagedTlsConfig,
    options: MaintenanceOptions,
    connector: Connector,
    dns: Cloudflare,
    /// Connected on the first due domain, and again after a failed connection.
    issuer: Option<Issuer>,
}

impl Maintenance {
    pub fn new(
        db: DatabaseConnection,
        config: ManagedTlsConfig,
        options: MaintenanceOptions,
    ) -> io::Result<Self> {
        let connector = connector(config.ca_bundle.as_deref())?;
        let dns = Cloudflare::new(
            connector.clone(),
            &options.cloudflare_api,
            config.cloudflare_token.clone(),
        );
        Ok(Self {
            db,
            config,
            options,
            connector,
            dns,
            issuer: None,
        })
    }

    /// Passes until `stop`; `wake` starts the next pass at once.
    pub async fn run(mut self, wake: Arc<Notify>, stop: CancellationToken) {
        log::info!(event = "tls.maintenance_started", domains = self.config.domains.len(), directory = self.config.directory.as_str(); "managed TLS maintenance started");
        loop {
            tokio::select! {
                biased;
                () = stop.cancelled() => return,
                report = self.pass() => {
                    log::debug!(event = "tls.pass_finished", issued = report.issued.len(), failed = report.failed.len(), skipped = report.skipped.len(); "managed TLS pass finished");
                }
            }
            let jitter = Duration::from_millis(fastrand::u64(0..=millis(MAX_JITTER)));
            tokio::select! {
                () = stop.cancelled() => return,
                () = tokio::time::sleep(self.options.interval + jitter) => {}
                () = wake.notified() => {}
            }
        }
    }

    pub async fn pass(&mut self) -> PassReport {
        let mut report = PassReport::default();
        match managed_tls::reconcile(&self.db, &self.config.domains).await {
            Ok(0) => {}
            Ok(retired) => {
                log::info!(event = "tls.domains_retired", count = retired; "domains no longer listed stop renewing");
            }
            Err(error) => {
                log::warn!(event = "tls.pass_failed", error:% = error; "could not read managed domains; retrying next pass");
                return report;
            }
        }
        if let Err(error) = managed_tls::purge_retired(&self.db).await {
            log::warn!(event = "tls.purge_failed", error:% = error; "could not remove retired domains");
        }
        self.warn_expiring().await;
        let due = match managed_tls::due(&self.db).await {
            Ok(due) => due,
            Err(error) => {
                log::warn!(event = "tls.pass_failed", error:% = error; "could not find due domains; retrying next pass");
                return report;
            }
        };
        for domain in due {
            match managed_tls::claim(&self.db, &domain).await {
                Ok(true) => {}
                Ok(false) => {
                    report.skipped.push(domain);
                    continue;
                }
                Err(error) => {
                    log::warn!(event = "tls.claim_failed", domain = domain.as_str(), error:% = error; "could not claim a domain");
                    continue;
                }
            }
            let issued = match self.issuer().await {
                Ok(issuer) => issuer.issue(&domain).await,
                Err(error) => Err(error),
            };
            match issued {
                Ok(certificate) => {
                    match managed_tls::record_issued(&self.db, &domain, &certificate).await {
                        Ok(revision) => {
                            log::info!(event = "tls.certificate_issued", domain = domain.as_str(), not_after:% = certificate.not_after, renew_at:% = certificate.renew_at(), revision = revision; "certificate issued");
                            report.issued.push(domain);
                        }
                        Err(error) => {
                            self.failed(
                                &domain,
                                &format!("could not store the certificate: {error}"),
                            )
                            .await;
                            report.failed.push(domain);
                        }
                    }
                }
                Err(error) => {
                    // A broken account or directory connection is rebuilt next time.
                    if matches!(error, IssueError::Acme(_) | IssueError::Account(_)) {
                        self.issuer = None;
                    }
                    self.failed(&domain, &error.to_string()).await;
                    report.failed.push(domain);
                }
            }
        }
        report
    }

    async fn issuer(&mut self) -> Result<&Issuer, IssueError> {
        if self.issuer.is_none() {
            let issuer = Issuer::connect(
                &self.db,
                &self.config,
                self.connector.clone(),
                self.dns.clone(),
            )
            .await?
            .with_propagation(self.options.propagation);
            self.issuer = Some(issuer);
        }
        Ok(self.issuer.as_ref().expect("connected above"))
    }

    async fn failed(&self, domain: &str, error: &str) {
        match managed_tls::record_failed(&self.db, domain, error).await {
            Ok(backoff) => {
                log::warn!(event = "tls.renewal_failed", domain = domain, error = error, retry_in_s = backoff.as_secs(); "certificate renewal failed");
            }
            Err(stored) => {
                log::error!(event = "tls.renewal_failed", domain = domain, error = error, store_error:% = stored; "certificate renewal failed and could not be recorded; the lease expires on its own");
            }
        }
    }

    async fn warn_expiring(&self) {
        let Ok(statuses) = managed_tls::status(&self.db).await else {
            return;
        };
        let now = Utc::now();
        for status in statuses.iter().filter(|status| status.listed) {
            if let Some(not_after) = status.not_after {
                let left = not_after.with_timezone(&Utc) - now;
                if left < chrono::TimeDelta::days(EXPIRY_WARNING_DAYS) {
                    log::warn!(event = "tls.certificate_expiring", domain = status.domain.as_str(), not_after:% = not_after, hours_left = left.num_hours(); "managed certificate expires soon");
                }
            }
        }
    }
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}
