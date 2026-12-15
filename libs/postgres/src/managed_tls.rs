//! Managed TLS state: the domains the admin maintains, their current certificates, and
//! the ACME account. Times come from the database clock. Issuing a domain takes minutes,
//! so a domain is claimed with a lease instead of a held lock.

use crate::{
    instances::from_now,
    models::{acme_accounts, managed_domains, tls_certificates},
    new_id, revision,
};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DatabaseConnection, DbErr, EntityTrait,
    FromQueryResult, JoinType, QueryFilter, QueryOrder, QuerySelect, RelationTrait, Set,
    TransactionTrait,
    prelude::{DateTimeWithTimeZone, Json},
    sea_query::{Expr, ExprTrait, OnConflict, Query},
};
use std::time::Duration;

/// How long one issuance may hold a domain before another admin may claim it.
pub const LEASE: Duration = Duration::from_secs(15 * 60);
const FIRST_BACKOFF: Duration = Duration::from_secs(3600);
const MAX_BACKOFF: Duration = Duration::from_secs(12 * 3600);
/// Bounds `last_error`, which comes from remote services.
const MAX_ERROR_LEN: usize = 1000;

/// A certificate the issuer obtained for a domain and its wildcard.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IssuedCertificate {
    pub names: Vec<String>,
    pub chain_pem: String,
    pub key_pem: String,
    pub not_before: DateTimeWithTimeZone,
    pub not_after: DateTimeWithTimeZone,
}

impl IssuedCertificate {
    /// When two thirds of the validity period have passed (Let's Encrypt's advice for
    /// clients without ACME Renewal Information).
    pub fn renew_at(&self) -> DateTimeWithTimeZone {
        self.not_before + (self.not_after - self.not_before) * 2 / 3
    }
}

/// The outcome of an emergency renewal request.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct RenewalRequest {
    /// Domains that will be renewed at the next maintenance pass.
    pub accepted: Vec<String>,
    /// Domains whose issuance is already running.
    pub running: Vec<String>,
}

/// One domain's state, without key material.
#[derive(Clone, Debug, PartialEq, Eq, FromQueryResult)]
pub struct DomainStatus {
    pub domain: String,
    pub listed: bool,
    pub status: String,
    pub failures: i32,
    pub last_error: Option<String>,
    pub next_attempt_at: DateTimeWithTimeZone,
    pub issuing: bool,
    pub renew_requested: bool,
    pub not_after: Option<DateTimeWithTimeZone>,
}

/// Lists exactly `listed`: new domains are added as pending, earlier ones listed again,
/// and every other domain is retired. Returns how many domains were retired.
pub async fn reconcile(db: &DatabaseConnection, listed: &[String]) -> Result<u64, DbErr> {
    let tx = db.begin().await?;
    if !listed.is_empty() {
        let rows = listed.iter().map(|domain| managed_domains::ActiveModel {
            domain: Set(domain.clone()),
            listed: Set(true),
            ..Default::default()
        });
        managed_domains::Entity::insert_many(rows)
            .on_conflict(
                OnConflict::column(managed_domains::Column::Domain)
                    .update_column(managed_domains::Column::Listed)
                    .value(
                        managed_domains::Column::UpdatedAt,
                        Expr::current_timestamp(),
                    )
                    .to_owned(),
            )
            .exec_without_returning(&tx)
            .await?;
    }
    let retired = managed_domains::Entity::update_many()
        .col_expr(managed_domains::Column::Listed, Expr::val(false))
        .col_expr(
            managed_domains::Column::UpdatedAt,
            Expr::current_timestamp(),
        )
        .filter(managed_domains::Column::Listed.eq(true))
        .filter(managed_domains::Column::Domain.is_not_in(listed.iter().map(String::as_str)))
        .exec(&tx)
        .await?
        .rows_affected;
    tx.commit().await?;
    Ok(retired)
}

/// Listed domains whose lease is free and whose renewal time has come, or whose renewal
/// was requested.
pub async fn due(db: &impl ConnectionTrait) -> Result<Vec<String>, DbErr> {
    managed_domains::Entity::find()
        .select_only()
        .column(managed_domains::Column::Domain)
        .filter(managed_domains::Column::Listed.eq(true))
        .filter(lease_free())
        .filter(
            Condition::any()
                .add(managed_domains::Column::RenewRequestedAt.is_not_null())
                .add(
                    Expr::col(managed_domains::Column::NextAttemptAt)
                        .lte(Expr::current_timestamp()),
                ),
        )
        .order_by_asc(managed_domains::Column::Domain)
        .into_tuple()
        .all(db)
        .await
}

/// Takes the lease on a listed domain. Only the caller that gets `true` may issue it.
pub async fn claim(db: &impl ConnectionTrait, domain: &str) -> Result<bool, DbErr> {
    let claimed = managed_domains::Entity::update_many()
        .col_expr(managed_domains::Column::IssuingUntil, from_now(LEASE))
        .col_expr(
            managed_domains::Column::UpdatedAt,
            Expr::current_timestamp(),
        )
        .filter(managed_domains::Column::Domain.eq(domain))
        .filter(managed_domains::Column::Listed.eq(true))
        .filter(lease_free())
        .exec(db)
        .await?;
    Ok(claimed.rows_affected == 1)
}

/// Stores the certificate, schedules its renewal, releases the lease, and advances the
/// configuration revision, in one transaction. Returns the new revision.
pub async fn record_issued(
    db: &DatabaseConnection,
    domain: &str,
    certificate: &IssuedCertificate,
) -> Result<i64, DbErr> {
    let tx = db.begin().await?;
    tls_certificates::Entity::insert(tls_certificates::ActiveModel {
        domain: Set(domain.to_owned()),
        names: Set(certificate.names.clone()),
        chain_pem: Set(certificate.chain_pem.clone()),
        key_pem: Set(certificate.key_pem.clone()),
        not_before: Set(certificate.not_before),
        not_after: Set(certificate.not_after),
        ..Default::default()
    })
    .on_conflict(
        OnConflict::column(tls_certificates::Column::Domain)
            .update_columns([
                tls_certificates::Column::Names,
                tls_certificates::Column::ChainPem,
                tls_certificates::Column::KeyPem,
                tls_certificates::Column::NotBefore,
                tls_certificates::Column::NotAfter,
            ])
            .value(
                tls_certificates::Column::IssuedAt,
                Expr::current_timestamp(),
            )
            .to_owned(),
    )
    .exec_without_returning(&tx)
    .await?;
    managed_domains::Entity::update_many()
        .col_expr(managed_domains::Column::Status, Expr::val("issued"))
        .col_expr(managed_domains::Column::Failures, Expr::val(0))
        .col_expr(
            managed_domains::Column::LastError,
            Expr::val(None::<String>),
        )
        .col_expr(
            managed_domains::Column::NextAttemptAt,
            Expr::val(certificate.renew_at()),
        )
        .col_expr(
            managed_domains::Column::IssuingUntil,
            Expr::val(None::<DateTimeWithTimeZone>),
        )
        .col_expr(
            managed_domains::Column::RenewRequestedAt,
            Expr::val(None::<DateTimeWithTimeZone>),
        )
        .col_expr(
            managed_domains::Column::UpdatedAt,
            Expr::current_timestamp(),
        )
        .filter(managed_domains::Column::Domain.eq(domain))
        .exec(&tx)
        .await?;
    let revision = revision::advance(&tx).await?;
    tx.commit().await?;
    Ok(revision)
}

/// Records a failed attempt, releases the lease, and schedules the next attempt with
/// back-off. Returns that back-off.
pub async fn record_failed(
    db: &DatabaseConnection,
    domain: &str,
    error: &str,
) -> Result<Duration, DbErr> {
    let tx = db.begin().await?;
    // Read-modify-write of `failures`: lock the row.
    let failures: Option<i32> = managed_domains::Entity::find_by_id(domain)
        .select_only()
        .column(managed_domains::Column::Failures)
        .lock_exclusive()
        .into_tuple()
        .one(&tx)
        .await?;
    let failures = failures.unwrap_or(0).saturating_add(1);
    let backoff = backoff(failures);
    let error: String = error.chars().take(MAX_ERROR_LEN).collect();
    managed_domains::Entity::update_many()
        .col_expr(managed_domains::Column::Status, Expr::val("failed"))
        .col_expr(managed_domains::Column::Failures, Expr::val(failures))
        .col_expr(managed_domains::Column::LastError, Expr::val(error))
        .col_expr(managed_domains::Column::NextAttemptAt, from_now(backoff))
        .col_expr(
            managed_domains::Column::IssuingUntil,
            Expr::val(None::<DateTimeWithTimeZone>),
        )
        .col_expr(
            managed_domains::Column::RenewRequestedAt,
            Expr::val(None::<DateTimeWithTimeZone>),
        )
        .col_expr(
            managed_domains::Column::UpdatedAt,
            Expr::current_timestamp(),
        )
        .filter(managed_domains::Column::Domain.eq(domain))
        .exec(&tx)
        .await?;
    tx.commit().await?;
    Ok(backoff)
}

/// `1 h × 2^(failures − 1)`, at most 12 h.
pub fn backoff(failures: i32) -> Duration {
    // `Ord::min`: sea-query's `ExprTrait` also offers a `min` on every type.
    let doublings = Ord::min(u32::try_from(failures.saturating_sub(1)).unwrap_or(0), 16);
    Ord::min(FIRST_BACKOFF.saturating_mul(1 << doublings), MAX_BACKOFF)
}

/// Asks for an immediate renewal of `domain`, or of every listed domain, skipping domains
/// whose issuance is running. `None` when `domain` is not listed.
pub async fn request_renewal(
    db: &DatabaseConnection,
    domain: Option<&str>,
) -> Result<Option<RenewalRequest>, DbErr> {
    let tx = db.begin().await?;
    let mut listed = managed_domains::Entity::find()
        .select_only()
        .column(managed_domains::Column::Domain)
        .column_as(issuing(), "issuing")
        .filter(managed_domains::Column::Listed.eq(true))
        .order_by_asc(managed_domains::Column::Domain)
        .lock_exclusive();
    if let Some(domain) = domain {
        listed = listed.filter(managed_domains::Column::Domain.eq(domain));
    }
    let rows: Vec<(String, bool)> = listed.into_tuple().all(&tx).await?;
    if domain.is_some() && rows.is_empty() {
        return Ok(None);
    }
    let mut request = RenewalRequest::default();
    for (domain, issuing) in rows {
        if issuing {
            request.running.push(domain);
        } else {
            request.accepted.push(domain);
        }
    }
    if !request.accepted.is_empty() {
        managed_domains::Entity::update_many()
            .col_expr(
                managed_domains::Column::RenewRequestedAt,
                Expr::current_timestamp(),
            )
            .col_expr(
                managed_domains::Column::UpdatedAt,
                Expr::current_timestamp(),
            )
            .filter(
                managed_domains::Column::Domain.is_in(request.accepted.iter().map(String::as_str)),
            )
            .exec(&tx)
            .await?;
    }
    tx.commit().await?;
    Ok(Some(request))
}

/// Every domain with its certificate's expiry, ordered by domain. Never reads keys.
pub async fn status(db: &impl ConnectionTrait) -> Result<Vec<DomainStatus>, DbErr> {
    managed_domains::Entity::find()
        .select_only()
        .columns([
            managed_domains::Column::Domain,
            managed_domains::Column::Listed,
            managed_domains::Column::Status,
            managed_domains::Column::Failures,
            managed_domains::Column::LastError,
            managed_domains::Column::NextAttemptAt,
        ])
        .column_as(issuing(), "issuing")
        .column_as(
            managed_domains::Column::RenewRequestedAt.is_not_null(),
            "renew_requested",
        )
        .column_as(tls_certificates::Column::NotAfter, "not_after")
        .join(
            JoinType::LeftJoin,
            managed_domains::Relation::TlsCertificates.def(),
        )
        .order_by_asc(managed_domains::Column::Domain)
        .into_model()
        .all(db)
        .await
}

/// Deletes retired domains whose certificate has expired (or that never had one).
pub async fn purge_retired(db: &impl ConnectionTrait) -> Result<u64, DbErr> {
    let valid_certificate = Query::select()
        .expr(Expr::val(1))
        .from(tls_certificates::Entity)
        .and_where(
            Expr::col((tls_certificates::Entity, tls_certificates::Column::Domain))
                .equals((managed_domains::Entity, managed_domains::Column::Domain)),
        )
        .and_where(
            Expr::col((tls_certificates::Entity, tls_certificates::Column::NotAfter))
                .gt(Expr::current_timestamp()),
        )
        .to_owned();
    let deleted = managed_domains::Entity::delete_many()
        .filter(managed_domains::Column::Listed.eq(false))
        .filter(Expr::exists(valid_certificate).not())
        .exec(db)
        .await?;
    Ok(deleted.rows_affected)
}

/// Unexpired certificates, for the proxy's HTTPS listener.
pub async fn current_certificates(
    db: &impl ConnectionTrait,
) -> Result<Vec<tls_certificates::Model>, DbErr> {
    tls_certificates::Entity::find()
        .filter(Expr::col(tls_certificates::Column::NotAfter).gt(Expr::current_timestamp()))
        .order_by_asc(tls_certificates::Column::Domain)
        .all(db)
        .await
}

/// The stored ACME account credentials for `directory`.
pub async fn account(db: &impl ConnectionTrait, directory: &str) -> Result<Option<Json>, DbErr> {
    acme_accounts::Entity::find()
        .select_only()
        .column(acme_accounts::Column::Credentials)
        .filter(acme_accounts::Column::Directory.eq(directory))
        .into_tuple()
        .one(db)
        .await
}

/// Stores new account credentials unless another admin stored some first, and returns
/// the credentials to use.
pub async fn save_account(
    db: &impl ConnectionTrait,
    directory: &str,
    contact: Option<&str>,
    credentials: Json,
) -> Result<Json, DbErr> {
    acme_accounts::Entity::insert(acme_accounts::ActiveModel {
        id: Set(new_id()),
        directory: Set(directory.to_owned()),
        contact: Set(contact.map(str::to_owned)),
        credentials: Set(credentials),
        ..Default::default()
    })
    .on_conflict(
        OnConflict::column(acme_accounts::Column::Directory)
            .do_nothing()
            .to_owned(),
    )
    .exec_without_returning(db)
    .await?;
    account(db, directory)
        .await?
        .ok_or_else(|| DbErr::RecordNotFound("acme account".into()))
}

fn lease_free() -> Condition {
    Condition::any()
        .add(managed_domains::Column::IssuingUntil.is_null())
        .add(Expr::col(managed_domains::Column::IssuingUntil).lt(Expr::current_timestamp()))
}

/// Whether the lease is held now; false when there is none.
fn issuing() -> Expr {
    Expr::col((
        managed_domains::Entity,
        managed_domains::Column::IssuingUntil,
    ))
    .is_not_null()
    .and(
        Expr::col((
            managed_domains::Entity,
            managed_domains::Column::IssuingUntil,
        ))
        .gt(Expr::current_timestamp()),
    )
}
