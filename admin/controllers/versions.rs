//! Service versions: the version a registration names, the current version and replica
//! statuses, materializing the current version's rules into the tables the proxy reads,
//! and the operator endpoints.
//!
//! A version's rules are stored once, with their hash, and never change. The current
//! version is the highest stored, non-withdrawn version that has a replica whose rules
//! hash matches; it is raised automatically and lowered only by an operator.

use super::{
    AdminState, Error, Page, ReplicaAttribution, Result, commit, plugins, routes, rules, services,
};
use actix_web::{HttpRequest, HttpResponse, web};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait,
    IntoActiveModel, QueryFilter, QuerySelect, Set, TransactionTrait, sea_query::Expr,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{cmp::Ordering, collections::BTreeMap, fmt};
use vanguard_postgres::{
    models::{replicas, service_versions, services as service_model},
    replicas::{self as store, ReplicaRegistration, ReplicaStatus},
    service_rules::{RulesHash, ServiceRules},
};

pub(super) fn configure(config: &mut web::ServiceConfig) {
    config
        .service(
            web::resource("/services/{service}/current-version").route(web::put().to(move_current)),
        )
        .service(web::resource("/services/{service}/versions").route(web::get().to(list)))
        .service(web::resource("/services/{service}/versions/{version}").route(web::get().to(get)));
}

/// A SemVer 2.0.0 service version without build metadata. The client chooses it on each
/// registration; Vanguard never assigns one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ServiceVersion(semver::Version);

/// The longest version text accepted, build metadata included.
const MAX_VERSION_BYTES: usize = 128;

impl ServiceVersion {
    /// Parses a version from a request. Build metadata is ignored, so `1.4.0+a` and
    /// `1.4.0+b` are both `1.4.0`.
    pub(super) fn parse(value: &str) -> Result<Self> {
        if value.len() > MAX_VERSION_BYTES {
            return Err(Error::BadRequest("version must be at most 128 bytes"));
        }
        Self::from_text(value).ok_or(Error::BadRequest("version must be a SemVer 2.0.0 version"))
    }

    fn from_text(value: &str) -> Option<Self> {
        let mut version = semver::Version::parse(value).ok()?;
        version.build = semver::BuildMetadata::EMPTY;
        Some(Self(version))
    }

    /// Reads a stored version, which admin wrote in its stored form.
    fn stored(value: &str) -> Result<Self> {
        Self::from_text(value).ok_or(Error::Storage)
    }

    /// The stored and reported form. Versions of equal precedence have equal text.
    pub(super) fn as_str(&self) -> String {
        self.0.to_string()
    }
}

impl Ord for ServiceVersion {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.cmp_precedence(&other.0)
    }
}

impl PartialOrd for ServiceVersion {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl fmt::Display for ServiceVersion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// A stored version without its rules.
#[derive(Clone, Debug)]
struct StoredVersion {
    version: ServiceVersion,
    rules_hash: String,
    withdrawn: bool,
}

/// A replica as the status computation sees it.
#[derive(Clone, Debug)]
struct ReplicaState {
    id: String,
    version: ServiceVersion,
    rules_hash: String,
    status: Option<ReplicaStatus>,
}

/// The highest stored, non-withdrawn version that has a replica with matching rules,
/// never lower than `current`.
fn current_version(
    current: Option<&ServiceVersion>,
    stored: &[StoredVersion],
    replicas: &[ReplicaState],
) -> Option<ServiceVersion> {
    stored
        .iter()
        .filter(|candidate| {
            !candidate.withdrawn
                && replicas.iter().any(|replica| {
                    replica.version == candidate.version
                        && replica.rules_hash == candidate.rules_hash
                })
        })
        .map(|candidate| &candidate.version)
        .chain(current)
        .max()
        .cloned()
}

fn status(
    replica: &ReplicaState,
    stored: &[StoredVersion],
    current: Option<&ServiceVersion>,
) -> ReplicaStatus {
    match stored
        .iter()
        .find(|stored| stored.version == replica.version)
    {
        // Rejected: its rules were never stored.
        None => ReplicaStatus::Conflict,
        Some(stored) if stored.withdrawn || stored.rules_hash != replica.rules_hash => {
            ReplicaStatus::Conflict
        }
        Some(_) if Some(&replica.version) == current => ReplicaStatus::Current,
        // Lower than the current version, which never falls below a matching version.
        Some(_) => ReplicaStatus::Outdated,
    }
}

/// Why a replica that is not `current` receives no new requests.
fn reason(
    status: ReplicaStatus,
    version: &ServiceVersion,
    stored: Option<&StoredVersion>,
    current: Option<&ServiceVersion>,
    rejected: Option<&str>,
) -> Option<String> {
    Some(match status {
        ReplicaStatus::Current => return None,
        ReplicaStatus::Outdated => match current {
            Some(current) => {
                format!("version {current} is current; this replica receives no new requests")
            }
            None => "this replica receives no new requests".to_owned(),
        },
        ReplicaStatus::Conflict => match (rejected, stored) {
            (Some(rejected), _) => format!("version {version} was rejected: {rejected}"),
            (None, Some(stored)) if stored.withdrawn => format!(
                "version {version} was withdrawn by an operator; raise the version to register new rules"
            ),
            (None, Some(_)) => format!(
                "the rules differ from the rules stored for version {version}; raise the version when the rules change"
            ),
            (None, None) => format!("version {version} has no stored rules"),
        },
    })
}

async fn stored_versions(
    db: &impl ConnectionTrait,
    service_id: &str,
) -> Result<Vec<StoredVersion>> {
    use service_versions::Column;
    service_versions::Entity::find()
        .select_only()
        .columns([Column::Version, Column::RulesHash, Column::Withdrawn])
        .filter(Column::ServiceId.eq(service_id))
        .into_tuple::<(String, String, bool)>()
        .all(db)
        .await?
        .into_iter()
        .map(|(version, rules_hash, withdrawn)| {
            Ok(StoredVersion {
                version: ServiceVersion::stored(&version)?,
                rules_hash,
                withdrawn,
            })
        })
        .collect()
}

async fn replica_states(db: &impl ConnectionTrait, service_id: &str) -> Result<Vec<ReplicaState>> {
    use replicas::Column;
    replicas::Entity::find()
        .select_only()
        .columns([
            Column::Id,
            Column::Version,
            Column::RulesHash,
            Column::Status,
        ])
        .filter(Column::ServiceId.eq(service_id))
        .into_tuple::<(String, String, String, String)>()
        .all(db)
        .await?
        .into_iter()
        .map(|(id, version, rules_hash, status)| {
            Ok(ReplicaState {
                id,
                version: ServiceVersion::stored(&version)?,
                rules_hash,
                status: ReplicaStatus::parse(&status),
            })
        })
        .collect()
}

/// Recomputes every replica's status and stores the ones that changed, with one update
/// per status. Returns each replica's status by ID.
async fn store_statuses(
    tx: &DatabaseTransaction,
    service_id: &str,
    stored: &[StoredVersion],
    replicas: &[ReplicaState],
    current: Option<&ServiceVersion>,
) -> Result<BTreeMap<String, ReplicaStatus>> {
    let mut statuses = BTreeMap::new();
    let mut changed = BTreeMap::<&'static str, Vec<&str>>::new();
    for replica in replicas {
        let status = status(replica, stored, current);
        if replica.status != Some(status) {
            changed
                .entry(status.as_str())
                .or_default()
                .push(&replica.id);
        }
        statuses.insert(replica.id.clone(), status);
    }
    for (status, ids) in changed {
        replicas::Entity::update_many()
            .col_expr(replicas::Column::Status, Expr::value(status))
            .filter(replicas::Column::ServiceId.eq(service_id))
            .filter(replicas::Column::Id.is_in(ids))
            .exec(tx)
            .await?;
    }
    Ok(statuses)
}

/// Makes `version` current: sets it on the service with its limits, replaces the service's
/// routes, replica groups and plugins with its rules, keeping the IDs of those whose
/// names stay, and rebuilds every membership by group name.
async fn apply(
    tx: &DatabaseTransaction,
    service: service_model::Model,
    version: &ServiceVersion,
    rules: &ServiceRules,
) -> Result<service_model::Model> {
    let mut row = service.into_active_model();
    row.current_version = Set(Some(version.as_str()));
    services::UpstreamLimits::apply(rules, &mut row)?;
    let service = row.update(tx).await?;
    let routes = routes::replace(tx, &service.id, &rules.routes).await?;
    plugins::replace(tx, &service.id, rules, &routes).await?;
    store::rebuild_memberships(tx, &service.id, None).await?;
    Ok(service)
}

async fn stored_row(
    db: &impl ConnectionTrait,
    service_id: &str,
    version: &ServiceVersion,
) -> Result<Option<service_versions::Model>> {
    Ok(
        service_versions::Entity::find_by_id((service_id.to_owned(), version.as_str()))
            .one(db)
            .await?,
    )
}

fn stored_rules(row: &service_versions::Model) -> Result<ServiceRules> {
    serde_json::from_value(row.rules.clone()).map_err(|_| Error::Storage)
}

/// Loads a stored version's rules while a registration transaction holds the service lock.
#[allow(dead_code)]
pub(super) async fn rules_of(
    tx: &DatabaseTransaction,
    service_id: &str,
    version: &ServiceVersion,
) -> Result<Option<ServiceRules>> {
    stored_row(tx, service_id, version)
        .await?
        .map(|row| stored_rules(&row))
        .transpose()
}

/// The outcome of one startup registration.
pub(super) struct Registered {
    pub(super) status: ReplicaStatus,
    pub(super) version: ServiceVersion,
    pub(super) current_version: Option<ServiceVersion>,
    pub(super) reason: Option<String>,
    /// The current version before this registration, when the registration moved it.
    pub(super) moved_from: Option<Option<ServiceVersion>>,
    /// Why the version was rejected as a whole, when it was.
    pub(super) rejected: Option<String>,
    rules_replaced: bool,
}

impl Registered {
    /// The response body: `{status, version, current_version, reason?}`. The startup
    /// registration adds `signing_keys`.
    pub(super) fn view(&self) -> Value {
        let mut view = json!({
            "status": self.status.as_str(),
            "version": self.version.as_str(),
            "current_version": self.current_version.as_ref().map(ServiceVersion::as_str),
        });
        if let Some(reason) = &self.reason {
            view["reason"] = json!(reason);
        }
        view
    }

    /// Logs the registration, and a version change or rejection it caused, after commit.
    pub(super) fn log(&self, service: &str, replica: &str) {
        let version = self.version.as_str();
        let current = self.current_version.as_ref().map(ServiceVersion::as_str);
        if let Some(reason) = &self.rejected {
            log::warn!(event = "admin.version_rejected", service = service, version = version.as_str(), reason = reason.as_str(); "service version rejected");
        }
        if let Some(from) = &self.moved_from {
            let from = from.as_ref().map(ServiceVersion::as_str);
            log::info!(event = "admin.current_version_changed", service = service, from = from.as_deref(), to = current.as_deref(); "current version changed");
        }
        if self.rules_replaced {
            log::warn!(event = "admin.version_rules_replaced", service = service, version = version.as_str(); "development mode replaced the stored rules for an existing version");
        }
        log::info!(event = "admin.replica_registered", service = service, replica = replica, version = version.as_str(), status = self.status.as_str(), current_version = current.as_deref(); "replica registered");
    }
}

/// Applies one startup registration under the service row lock, which `service` holds:
/// stores the version's rules the first time it is seen (unless the version is rejected
/// as a whole), upserts the replica, raises the current version and materializes it when
/// it moved, and recomputes every replica's status.
pub(super) async fn register(
    tx: &DatabaseTransaction,
    service: service_model::Model,
    version: ServiceVersion,
    rules: &ServiceRules,
    hash: &RulesHash,
    replica: ReplicaRegistration<'_>,
    development: bool,
) -> Result<Registered> {
    let current = service
        .current_version
        .as_deref()
        .map(ServiceVersion::stored)
        .transpose()?;
    let replica_id = replica.id;
    let mut rejected = None;
    let existing = stored_row(tx, &service.id, &version).await?;
    let mut rules_replaced = false;
    if let Some(row) = &existing
        && development
        && !row.withdrawn
        && row.rules_hash != hash.as_str()
    {
        if let Err(reason) = rules::check_global_state(tx, &service.id, rules).await? {
            return Err(Error::Rejected(reason));
        }
        service_versions::Entity::update_many()
            .col_expr(
                service_versions::Column::Rules,
                Expr::value(serde_json::to_value(rules).map_err(|_| Error::Storage)?),
            )
            .col_expr(
                service_versions::Column::RulesHash,
                Expr::value(hash.as_str()),
            )
            .filter(service_versions::Column::ServiceId.eq(&service.id))
            .filter(service_versions::Column::Version.eq(version.as_str()))
            .exec(tx)
            .await?;
        rules_replaced = true;
    }
    if existing.is_none() {
        // Only a version that can become current is checked against global state; a lower
        // one cannot become current on its own.
        let check = if current.as_ref().is_none_or(|current| &version > current) {
            rules::check_global_state(tx, &service.id, rules).await?
        } else {
            Ok(())
        };
        match check {
            Ok(()) => {
                let document = serde_json::to_value(rules).map_err(|_| Error::Storage)?;
                service_versions::Entity::insert(service_versions::ActiveModel {
                    service_id: Set(service.id.clone()),
                    version: Set(version.as_str()),
                    rules: Set(document),
                    rules_hash: Set(hash.as_str().to_owned()),
                    withdrawn: Set(false),
                })
                .exec_without_returning(tx)
                .await?;
            }
            // Not stored, so the next registration of this version is checked again.
            Err(reason) => rejected = Some(reason),
        }
    }
    store::register(tx, &service.id, replica).await?;

    let stored = stored_versions(tx, &service.id).await?;
    let replicas = replica_states(tx, &service.id).await?;
    let next = current_version(current.as_ref(), &stored, &replicas);
    let service_id = service.id.clone();
    let moved_from = match &next {
        Some(next) if Some(next) != current.as_ref() => {
            let row = stored_row(tx, &service_id, next)
                .await?
                .ok_or(Error::Storage)?;
            apply(tx, service, next, &stored_rules(&row)?).await?;
            Some(current)
        }
        _ => {
            if rules_replaced && current.as_ref() == Some(&version) {
                apply(tx, service, &version, rules).await?;
            } else {
                store::rebuild_memberships(tx, &service_id, Some(replica_id)).await?;
            }
            None
        }
    };
    let statuses = store_statuses(tx, &service_id, &stored, &replicas, next.as_ref()).await?;
    let status = *statuses.get(replica_id).ok_or(Error::Storage)?;
    let stored_version = stored.iter().find(|stored| stored.version == version);
    Ok(Registered {
        status,
        reason: reason(
            status,
            &version,
            stored_version,
            next.as_ref(),
            rejected.as_deref(),
        ),
        version,
        current_version: next,
        moved_from,
        rejected,
        rules_replaced,
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CurrentVersionInput {
    version: String,
}

/// Moves the current version to a stored version, usually back after a bad release. Every
/// stored version above the target is withdrawn, so neither its replicas nor its next
/// registrations raise the current version again; a version never stored before still
/// advances normally. Moving forward to a withdrawn version clears its flag.
async fn move_current(
    state: web::Data<AdminState>,
    path: web::Path<String>,
    attribution: ReplicaAttribution,
    body: web::Json<CurrentVersionInput>,
) -> Result<HttpResponse> {
    let target = ServiceVersion::parse(&body.version)?;
    let tx = state.db.begin().await?;
    let service = services::lock(&tx, &path).await?;
    let row = stored_row(&tx, &service.id, &target)
        .await?
        .ok_or(Error::NotFound("service version"))?;
    let rules = stored_rules(&row)?;
    if let Err(reason) = rules::check_global_state(&tx, &service.id, &rules).await? {
        return Err(Error::Rejected(format!(
            "version {target} was rejected: {reason}"
        )));
    }
    let previous = service.current_version.clone();
    let above: Vec<String> = stored_versions(&tx, &service.id)
        .await?
        .into_iter()
        .filter(|stored| stored.version > target)
        .map(|stored| stored.version.as_str())
        .collect();
    if !above.is_empty() {
        service_versions::Entity::update_many()
            .col_expr(service_versions::Column::Withdrawn, Expr::value(true))
            .filter(service_versions::Column::ServiceId.eq(&service.id))
            .filter(service_versions::Column::Version.is_in(above.iter().map(String::as_str)))
            .exec(&tx)
            .await?;
    }
    if row.withdrawn {
        let mut row = row.into_active_model();
        row.withdrawn = Set(false);
        row.update(&tx).await?;
    }
    let service = apply(&tx, service, &target, &rules).await?;
    let stored = stored_versions(&tx, &service.id).await?;
    let replicas = replica_states(&tx, &service.id).await?;
    store_statuses(&tx, &service.id, &stored, &replicas, Some(&target)).await?;
    let name = service.name.clone();
    let response = services::view(&tx, service).await?;
    commit(tx, "service", &name, &attribution).await?;
    let to = target.as_str();
    let withdrawn = above.join(",");
    log::info!(event = "admin.current_version_changed", service = name.as_str(), from = previous.as_deref(), to = to.as_str(), operator = true, withdrawn = withdrawn.as_str(); "current version moved by an operator");
    Ok(HttpResponse::Ok().json(response))
}

/// The service's stored versions without their rules, paged by version text.
async fn list(
    state: web::Data<AdminState>,
    path: web::Path<String>,
    request: HttpRequest,
    page: web::Query<Page>,
) -> Result<HttpResponse> {
    use service_versions::Column;
    let tx = state.snapshot().await?;
    let service = services::find(&tx, &path).await?;
    let rows = page
        .apply(
            service_versions::Entity::find().filter(Column::ServiceId.eq(&service.id)),
            Column::Version,
        )?
        .select_only()
        .columns([Column::Version, Column::RulesHash, Column::Withdrawn])
        .into_tuple::<(String, String, bool)>()
        .all(&tx)
        .await?;
    tx.commit().await?;
    let current = service.current_version;
    Ok(page.response(
        &request,
        rows,
        |(version, _, _)| version,
        |(version, rules_hash, withdrawn)| {
            json!({"version": version, "rules_hash": rules_hash, "withdrawn": withdrawn,
                "current": current.as_deref() == Some(version.as_str())})
        },
    ))
}

/// One stored version with its rules.
async fn get(
    state: web::Data<AdminState>,
    path: web::Path<(String, String)>,
) -> Result<HttpResponse> {
    let (service, version) = path.into_inner();
    let version = ServiceVersion::parse(&version)?;
    let tx = state.snapshot().await?;
    let service = services::find(&tx, &service).await?;
    let row = stored_row(&tx, &service.id, &version)
        .await?
        .ok_or(Error::NotFound("service version"))?;
    tx.commit().await?;
    let current = service.current_version.as_deref() == Some(row.version.as_str());
    Ok(
        HttpResponse::Ok().json(json!({"version": row.version, "rules_hash": row.rules_hash,
        "withdrawn": row.withdrawn, "current": current, "rules": row.rules})),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn version(value: &str) -> ServiceVersion {
        ServiceVersion::parse(value).expect("valid version")
    }

    fn stored(value: &str, hash: &str) -> StoredVersion {
        StoredVersion {
            version: version(value),
            rules_hash: hash.into(),
            withdrawn: false,
        }
    }

    fn replica(id: &str, value: &str, hash: &str) -> ReplicaState {
        ReplicaState {
            id: id.into(),
            version: version(value),
            rules_hash: hash.into(),
            status: None,
        }
    }

    fn statuses(
        stored: &[StoredVersion],
        replicas: &[ReplicaState],
        current: Option<&ServiceVersion>,
    ) -> Vec<ReplicaStatus> {
        replicas
            .iter()
            .map(|replica| status(replica, stored, current))
            .collect()
    }

    #[test]
    fn build_metadata_is_ignored() {
        assert_eq!(version("1.4.0+a1b2"), version("1.4.0+c3d4"));
        assert_eq!(version("1.4.0+a1b2").as_str(), "1.4.0");
        assert_eq!(version("1.4.0-rc.1+build.7").as_str(), "1.4.0-rc.1");
    }

    #[test]
    fn versions_are_ordered_by_precedence() {
        assert!(version("1.4.0-rc.1") < version("1.4.0"));
        assert!(version("1.4.0-alpha") < version("1.4.0-alpha.1"));
        assert!(version("1.4.0-rc.2") < version("1.4.0-rc.10"));
        assert!(version("1.10.0") > version("1.9.0"));
        assert!(version("0.0.0") < version("0.0.1"));
        assert_eq!(
            version("2.0.0").cmp(&version("2.0.0+other")),
            Ordering::Equal
        );
    }

    #[test]
    fn malformed_or_oversized_versions_are_refused() {
        for value in [
            "1.2", "v1.2.0", "01.2.0", "1.2.0-", "latest", "", " 1.2.0", "1.2.0 ",
        ] {
            assert!(
                matches!(
                    ServiceVersion::parse(value),
                    Err(Error::BadRequest("version must be a SemVer 2.0.0 version"))
                ),
                "{value:?}"
            );
        }
        let longest = format!("1.0.0-{}", "a".repeat(MAX_VERSION_BYTES - 6));
        assert_eq!(longest.len(), MAX_VERSION_BYTES);
        assert!(ServiceVersion::parse(&longest).is_ok());
        let oversized = format!("{longest}a");
        assert!(matches!(
            ServiceVersion::parse(&oversized),
            Err(Error::BadRequest("version must be at most 128 bytes"))
        ));
    }

    #[test]
    fn the_current_version_only_moves_forward() {
        let stored = [stored("1.4.0", "a"), stored("1.5.0", "b")];
        let replicas = [replica("r1", "1.4.0", "a"), replica("r2", "1.5.0", "b")];
        assert_eq!(
            current_version(None, &stored, &replicas),
            Some(version("1.5.0"))
        );
        // A lower candidate never lowers it, and a current version without replicas stays.
        assert_eq!(
            current_version(Some(&version("2.0.0")), &stored, &replicas),
            Some(version("2.0.0"))
        );
        assert_eq!(
            statuses(&stored, &replicas, Some(&version("1.5.0"))),
            [ReplicaStatus::Outdated, ReplicaStatus::Current]
        );
    }

    #[test]
    fn removing_the_last_replica_keeps_the_current_version() {
        let stored = [stored("1.4.0", "a"), stored("1.5.0", "b")];
        let remaining = [replica("r1", "1.4.0", "a")];
        let current = version("1.5.0");
        assert_eq!(
            current_version(Some(&current), &stored, &remaining),
            Some(current.clone())
        );
        assert_eq!(
            statuses(&stored, &remaining, Some(&current)),
            [ReplicaStatus::Outdated]
        );
    }

    #[test]
    fn a_rejected_version_is_a_conflict_and_never_current() {
        let stored = [stored("1.4.0", "a")];
        let replicas = [replica("r1", "1.4.0", "a"), replica("r2", "1.5.0", "b")];
        let next = current_version(Some(&version("1.4.0")), &stored, &replicas);
        assert_eq!(next, Some(version("1.4.0")));
        assert_eq!(
            statuses(&stored, &replicas, next.as_ref()),
            [ReplicaStatus::Current, ReplicaStatus::Conflict]
        );
        // A new service whose first version was rejected has no current version.
        assert_eq!(current_version(None, &[], &replicas[1..]), None);
        assert_eq!(
            reason(
                ReplicaStatus::Conflict,
                &version("1.5.0"),
                None,
                next.as_ref(),
                Some("caller group 01J does not exist")
            )
            .as_deref(),
            Some("version 1.5.0 was rejected: caller group 01J does not exist")
        );
    }

    #[test]
    fn a_withdrawn_version_is_a_conflict_and_never_current() {
        let mut withdrawn = stored("1.5.0", "b");
        withdrawn.withdrawn = true;
        let stored = [stored("1.4.0", "a"), withdrawn];
        let replicas = [replica("r1", "1.4.0", "a"), replica("r2", "1.5.0", "b")];
        let next = current_version(Some(&version("1.4.0")), &stored, &replicas);
        assert_eq!(next, Some(version("1.4.0")));
        assert_eq!(
            statuses(&stored, &replicas, next.as_ref()),
            [ReplicaStatus::Current, ReplicaStatus::Conflict]
        );
        // A version above it that was never stored still advances.
        let mut newer = stored.to_vec();
        newer.push(self::stored("1.5.1", "c"));
        let mut replicas = replicas.to_vec();
        replicas.push(replica("r3", "1.5.1", "c"));
        assert_eq!(
            current_version(next.as_ref(), &newer, &replicas),
            Some(version("1.5.1"))
        );
    }

    #[test]
    fn a_hash_mismatch_is_a_conflict_even_on_a_lower_version() {
        let stored = [stored("1.4.0", "a"), stored("1.5.0", "b")];
        let replicas = [
            replica("r1", "1.4.0", "other"),
            replica("r2", "1.5.0", "b"),
            replica("r3", "1.5.0", "other"),
        ];
        let next = current_version(None, &stored, &replicas);
        assert_eq!(next, Some(version("1.5.0")));
        assert_eq!(
            statuses(&stored, &replicas, next.as_ref()),
            [
                ReplicaStatus::Conflict,
                ReplicaStatus::Current,
                ReplicaStatus::Conflict
            ]
        );
        // A mismatching replica alone never makes its version current.
        assert_eq!(current_version(None, &stored, &replicas[..1]), None);
        assert_eq!(
            reason(
                ReplicaStatus::Conflict,
                &version("1.5.0"),
                Some(&stored[1]),
                next.as_ref(),
                None
            )
            .as_deref(),
            Some(
                "the rules differ from the rules stored for version 1.5.0; raise the version when the rules change"
            )
        );
    }

    #[test]
    fn reasons_name_the_current_version() {
        let current = version("1.5.0");
        assert_eq!(
            reason(
                ReplicaStatus::Outdated,
                &version("1.4.0"),
                None,
                Some(&current),
                None
            )
            .as_deref(),
            Some("version 1.5.0 is current; this replica receives no new requests")
        );
        assert_eq!(
            reason(ReplicaStatus::Current, &current, None, Some(&current), None),
            None
        );
    }
}
