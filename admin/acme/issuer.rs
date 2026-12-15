//! Issues one certificate per domain, covering the domain and its wildcard, from an ACME
//! directory with DNS-01 TXT records in the domain's Cloudflare zone. The flow follows
//! gate-man's `generate_cert`, with a stored account and records tracked by ID.

use super::{
    cloudflare::{Cloudflare, CloudflareError, Zone},
    http::{AcmeHttp, Connector},
};
use chrono::DateTime;
use instant_acme::{
    Account, AccountCredentials, AuthorizationStatus, ChallengeType, Identifier, NewAccount,
    NewOrder, Order, OrderStatus, RetryPolicy,
};
use sea_orm::DbErr;
use std::time::Duration;
use vanguard_config::ManagedTlsConfig;
use vanguard_postgres::{
    DatabaseConnection,
    managed_tls::{self, IssuedCertificate},
};

#[derive(Debug, thiserror::Error)]
pub enum IssueError {
    #[error(transparent)]
    Cloudflare(#[from] CloudflareError),
    #[error("ACME request failed: {0}")]
    Acme(#[from] instant_acme::Error),
    #[error("the ACME server offered no DNS-01 challenge for {0}")]
    NoDns01(String),
    #[error("ACME authorization for {domain} is {status:?}")]
    Authorization {
        domain: String,
        status: AuthorizationStatus,
    },
    #[error("ACME order for {domain} ended {status:?}{problem}")]
    Order {
        domain: String,
        status: OrderStatus,
        problem: String,
    },
    #[error("the issued certificate is unusable: {0}")]
    Certificate(&'static str),
    #[error("the stored ACME account is unusable: {0}")]
    Account(String),
    #[error("storage failed: {0}")]
    Storage(#[from] DbErr),
}

pub struct Issuer {
    account: Account,
    dns: Cloudflare,
    propagation: Duration,
    polling: RetryPolicy,
}

impl Issuer {
    /// Waiting for new TXT records to reach Cloudflare's authoritative servers.
    pub const PROPAGATION: Duration = Duration::from_secs(30);

    /// Uses the account stored for the configured directory, or registers one and stores
    /// it. When two admins register at once, both use the account stored first.
    pub async fn connect(
        db: &DatabaseConnection,
        config: &ManagedTlsConfig,
        connector: Connector,
        dns: Cloudflare,
    ) -> Result<Self, IssueError> {
        let http = || Box::new(AcmeHttp::new(connector.clone()));
        let restore = |credentials: serde_json::Value| async {
            let credentials: AccountCredentials = serde_json::from_value(credentials)
                .map_err(|error| IssueError::Account(error.to_string()))?;
            Ok::<_, IssueError>(
                Account::builder_with_http(http())
                    .from_credentials(credentials)
                    .await?,
            )
        };
        let account = match managed_tls::account(db, &config.directory).await? {
            Some(credentials) => restore(credentials).await?,
            None => {
                let contact = config.email.as_ref().map(|email| format!("mailto:{email}"));
                let contacts: Vec<&str> = contact.iter().map(String::as_str).collect();
                let (account, credentials) = Account::builder_with_http(http())
                    .create(
                        &NewAccount {
                            contact: &contacts,
                            terms_of_service_agreed: true,
                            only_return_existing: false,
                        },
                        config.directory.clone(),
                        None,
                    )
                    .await?;
                let ours = serde_json::to_value(&credentials)
                    .map_err(|error| IssueError::Account(error.to_string()))?;
                let stored = managed_tls::save_account(
                    db,
                    &config.directory,
                    config.email.as_deref(),
                    ours.clone(),
                )
                .await?;
                if stored == ours {
                    log::info!(event = "tls.account_created", account = account.id(); "registered an ACME account");
                    account
                } else {
                    restore(stored).await?
                }
            }
        };
        Ok(Self {
            account,
            dns,
            propagation: Self::PROPAGATION,
            polling: RetryPolicy::new()
                .initial_delay(Duration::from_secs(1))
                .backoff(1.5)
                .timeout(Duration::from_secs(180)),
        })
    }

    /// Replaces the propagation wait, for test servers that answer at once.
    pub fn with_propagation(mut self, propagation: Duration) -> Self {
        self.propagation = propagation;
        self
    }

    /// Orders a certificate for `domain` and `*.domain`. Every TXT record it creates is
    /// deleted again, whatever the outcome.
    pub async fn issue(&self, domain: &str) -> Result<IssuedCertificate, IssueError> {
        let zone = self.dns.zone_for(domain).await?;
        let record = format!("_acme-challenge.{domain}");
        // Records an interrupted attempt left would only clutter the zone.
        for stale in self.dns.txt_records(&zone, &record).await? {
            self.dns.delete_record(&zone, &stale).await?;
        }
        let names = vec![domain.to_owned(), format!("*.{domain}")];
        let identifiers: Vec<Identifier> = names.iter().cloned().map(Identifier::Dns).collect();
        let mut order = self.account.new_order(&NewOrder::new(&identifiers)).await?;
        let mut created = Vec::new();
        let outcome = self
            .complete(&mut order, domain, &zone, &record, &mut created)
            .await;
        for id in &created {
            if let Err(error) = self.dns.delete_record(&zone, id).await {
                log::warn!(event = "tls.challenge_cleanup_failed", domain = domain, error:% = error; "could not delete an ACME challenge record");
            }
        }
        let (key_pem, chain_pem) = outcome?;
        let (not_before, not_after) = validity(&chain_pem)?;
        Ok(IssuedCertificate {
            names,
            chain_pem,
            key_pem,
            not_before,
            not_after,
        })
    }

    /// Answers the challenges and finalizes the order; returns the key and the chain.
    async fn complete(
        &self,
        order: &mut Order,
        domain: &str,
        zone: &Zone,
        record: &str,
        created: &mut Vec<String>,
    ) -> Result<(String, String), IssueError> {
        // Two passes: create every record, wait once, then ask for validation.
        let values = challenges(order, domain, false).await?;
        for value in &values {
            created.push(self.dns.create_txt(zone, record, value).await?);
        }
        if !values.is_empty() {
            tokio::time::sleep(self.propagation).await;
            challenges(order, domain, true).await?;
        }
        let status = order.poll_ready(&self.polling).await?;
        if status != OrderStatus::Ready {
            let problem = order
                .state()
                .error
                .as_ref()
                .map(|problem| format!(": {problem}"))
                .unwrap_or_default();
            return Err(IssueError::Order {
                domain: domain.to_owned(),
                status,
                problem,
            });
        }
        let key_pem = order.finalize().await?;
        let chain_pem = order.poll_certificate(&self.polling).await?;
        Ok((key_pem, chain_pem))
    }
}

/// The DNS-01 values of the pending authorizations, or, with `ready`, marks each pending
/// challenge ready for validation.
async fn challenges(
    order: &mut Order,
    domain: &str,
    ready: bool,
) -> Result<Vec<String>, IssueError> {
    let mut values = Vec::new();
    let mut authorizations = order.authorizations();
    while let Some(authorization) = authorizations.next().await {
        let mut authorization = authorization?;
        match authorization.status {
            AuthorizationStatus::Pending => {}
            AuthorizationStatus::Valid => continue,
            status => {
                return Err(IssueError::Authorization {
                    domain: domain.to_owned(),
                    status,
                });
            }
        }
        let mut challenge = authorization
            .challenge(ChallengeType::Dns01)
            .ok_or_else(|| IssueError::NoDns01(domain.to_owned()))?;
        if ready {
            challenge.set_ready().await?;
        } else {
            values.push(challenge.key_authorization().dns_value());
        }
    }
    Ok(values)
}

/// The leaf certificate's validity period; the leaf comes first in the chain.
fn validity(
    chain_pem: &str,
) -> Result<
    (
        sea_orm::prelude::DateTimeWithTimeZone,
        sea_orm::prelude::DateTimeWithTimeZone,
    ),
    IssueError,
> {
    let (_, pem) = x509_parser::pem::parse_x509_pem(chain_pem.as_bytes())
        .map_err(|_| IssueError::Certificate("the chain is not PEM"))?;
    let leaf = pem
        .parse_x509()
        .map_err(|_| IssueError::Certificate("the leaf certificate is not X.509"))?;
    let time = |seconds: i64| {
        DateTime::from_timestamp(seconds, 0)
            .map(|time| time.fixed_offset())
            .ok_or(IssueError::Certificate("the validity is out of range"))
    };
    let validity = leaf.validity();
    Ok((
        time(validity.not_before.timestamp())?,
        time(validity.not_after.timestamp())?,
    ))
}
