mod caller_groups;
mod middleware;
mod plugins;
mod proxy_instances;
mod replica_groups;
mod replicas;
mod routes;
mod rules;
mod services;
pub(crate) mod tls;
mod versions;

use actix_web::{
    FromRequest, HttpRequest, HttpResponse, ResponseError, dev::Payload, error::JsonPayloadError,
    http::StatusCode, web,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use sea_orm::{
    AccessMode, ColumnTrait, DatabaseConnection, DatabaseTransaction, DbErr, EntityTrait,
    IsolationLevel, QueryFilter, QueryOrder, QuerySelect, RuntimeErr, SqlErr, TransactionTrait,
    sea_query::Expr,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::json;
use std::{collections::HashSet, future::Ready, hash::Hash};
use ulid::Ulid;
use url::Url;

pub(crate) struct AdminState {
    pub(crate) db: DatabaseConnection,
}

impl AdminState {
    pub(crate) fn new(db: DatabaseConnection) -> Self {
        Self { db }
    }

    async fn snapshot(&self) -> Result<DatabaseTransaction> {
        Ok(self
            .db
            .begin_with_config(
                Some(IsolationLevel::RepeatableRead),
                Some(AccessMode::ReadOnly),
            )
            .await?)
    }
}

pub(crate) fn configure(config: &mut web::ServiceConfig) {
    config.app_data(
        web::QueryConfig::default()
            .error_handler(|_, _| Error::BadRequest("invalid query parameters").into()),
    );
    config.app_data(
        web::JsonConfig::default()
            .limit(256 * 1024)
            .error_handler(|error, _| {
                match error {
                    JsonPayloadError::Overflow { .. }
                    | JsonPayloadError::OverflowKnownLength { .. } => Error::TooLarge,
                    _ => Error::BadRequest("expected a valid JSON request body"),
                }
                .into()
            }),
    );
    services::configure(config);
    routes::configure(config);
    replica_groups::configure(config);
    replicas::configure(config);
    caller_groups::configure(config);
    middleware::configure(config);
    plugins::configure(config);
    versions::configure(config);
    proxy_instances::configure(config);
    config.service(web::resource("/config/revision").route(web::get().to(revision)));
}

async fn revision(state: web::Data<AdminState>) -> Result<HttpResponse> {
    let revision = vanguard_postgres::revision::current(&state.db).await?;
    Ok(HttpResponse::Ok().json(json!({"revision": revision})))
}

#[derive(Debug, thiserror::Error)]
pub(super) enum Error {
    #[error("{0}")]
    BadRequest(&'static str),
    /// A rejected value whose message names the offending field.
    #[error("{0}")]
    InvalidInput(String),
    #[error("{0} not found")]
    NotFound(&'static str),
    #[error("{0}")]
    Conflict(&'static str),
    /// A change refused because of state it conflicts with; the message gives the reason.
    #[error("{0}")]
    Rejected(String),
    #[error("{0}")]
    Forbidden(&'static str),
    #[error("request body is too large")]
    TooLarge,
    #[error("storage is unavailable")]
    Unavailable,
    #[error("storage operation failed")]
    Storage,
}

type Result<T> = std::result::Result<T, Error>;

impl ResponseError for Error {
    fn status_code(&self) -> StatusCode {
        match self {
            Self::BadRequest(_) | Self::InvalidInput(_) => StatusCode::BAD_REQUEST,
            Self::NotFound(_) => StatusCode::NOT_FOUND,
            Self::Conflict(_) | Self::Rejected(_) => StatusCode::CONFLICT,
            Self::Forbidden(_) => StatusCode::FORBIDDEN,
            Self::TooLarge => StatusCode::PAYLOAD_TOO_LARGE,
            Self::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
            Self::Storage => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    fn error_response(&self) -> HttpResponse {
        HttpResponse::build(self.status_code()).json(json!({"message": self.to_string()}))
    }
}

impl From<DbErr> for Error {
    fn from(error: DbErr) -> Self {
        match error.sql_err() {
            Some(SqlErr::UniqueConstraintViolation(_)) => {
                return Self::Conflict("resource already exists");
            }
            Some(SqlErr::ForeignKeyConstraintViolation(_)) => {
                return Self::Conflict("resource reference does not exist or is still in use");
            }
            _ => {}
        }
        let error = match error {
            DbErr::ConnectionAcquire(_) | DbErr::Conn(_) => Self::Unavailable,
            DbErr::Exec(RuntimeErr::SqlxError(error))
            | DbErr::Query(RuntimeErr::SqlxError(error))
                if error
                    .as_database_error()
                    .and_then(|error| error.code())
                    .as_deref()
                    == Some("23001") =>
            {
                return Self::Conflict("resource is still in use");
            }
            _ => Self::Storage,
        };
        log::error!(event = "admin.storage_failed", status = error.status_code().as_u16(); "{error}");
        error
    }
}

#[derive(Deserialize)]
struct Page {
    #[serde(default = "default_size")]
    size: u8,
    offset: Option<String>,
}

#[derive(Serialize)]
struct Collection<T> {
    data: Vec<T>,
    offset: Option<String>,
    next: Option<String>,
}

fn default_size() -> u8 {
    50
}

impl Page {
    fn apply<E: EntityTrait>(
        &self,
        mut query: sea_orm::Select<E>,
        column: E::Column,
    ) -> Result<sea_orm::Select<E>> {
        if !(1..=100).contains(&self.size) {
            return Err(Error::BadRequest("size must be between 1 and 100"));
        }
        if let Some(offset) = &self.offset {
            if offset.len() > 172 {
                return Err(Error::BadRequest("invalid offset"));
            }
            let value = URL_SAFE_NO_PAD
                .decode(offset)
                .ok()
                .and_then(|bytes| String::from_utf8(bytes).ok())
                // Every list pages by a resource name or a replica ID; the decoded value is
                // only ever a bound comparison parameter.
                .filter(|value| valid_name(value) || valid_replica_id(value))
                .ok_or(Error::BadRequest("invalid offset"))?;
            query = query.filter(column.gt(value));
        }
        Ok(query.order_by_asc(column).limit(u64::from(self.size) + 1))
    }

    fn response<T, V: Serialize>(
        &self,
        request: &HttpRequest,
        mut rows: Vec<T>,
        key: impl Fn(&T) -> &str,
        view: impl FnMut(T) -> V,
    ) -> HttpResponse {
        let offset = if rows.len() > usize::from(self.size) {
            rows.pop();
            rows.last().map(|row| URL_SAFE_NO_PAD.encode(key(row)))
        } else {
            None
        };
        let next = offset
            .as_ref()
            .map(|offset| format!("{}?size={}&offset={offset}", request.path(), self.size));
        HttpResponse::Ok().json(Collection {
            data: rows.into_iter().map(view).collect(),
            offset,
            next,
        })
    }
}

fn name(value: &str) -> Result<()> {
    if !valid_name(value) || id(value).is_ok() {
        return Err(Error::BadRequest("invalid resource name"));
    }
    Ok(())
}

fn valid_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && !matches!(value, "." | "..")
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._~-".contains(&b))
}

/// 1–128 bytes of `[A-Za-z0-9._:-]`, excluding `.` and `..` (dot segments in a path).
/// The SDK applies the same rule to the replica ID it is constructed with.
fn valid_replica_id(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && !matches!(value, "." | "..")
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
}

/// A replica ID from a path, or `400 "invalid replica ID"`.
fn replica_id(value: &str) -> Result<&str> {
    if valid_replica_id(value) {
        Ok(value)
    } else {
        Err(Error::BadRequest("invalid replica ID"))
    }
}

fn select_name_or_id<C: ColumnTrait>(value: &str, name: C, key: C) -> Expr {
    if id(value).is_ok() {
        key.eq(value)
    } else {
        name.eq(value)
    }
}

#[derive(Deserialize)]
struct Named<T> {
    name: String,
    #[serde(flatten)]
    body: T,
}

fn patch<T: DeserializeOwned>(
    mut existing: serde_json::Value,
    fields: serde_json::Map<String, serde_json::Value>,
) -> Result<T> {
    let object = existing.as_object_mut().ok_or(Error::Storage)?;
    for (key, value) in fields {
        if !object.contains_key(&key) {
            return Err(Error::BadRequest("unknown or immutable field"));
        }
        object.insert(key, value);
    }
    serde_json::from_value(existing).map_err(|_| Error::BadRequest("invalid patch field value"))
}

fn id(value: &str) -> Result<Ulid> {
    let id = value
        .parse::<Ulid>()
        .map_err(|_| Error::BadRequest("invalid ULID"))?;
    if id.to_string() != value {
        return Err(Error::BadRequest("expected a canonical ULID"));
    }
    Ok(id)
}

fn endpoint(value: &str, schemes: &[&str]) -> Result<String> {
    let invalid =
        Error::BadRequest("expected a supported endpoint URL without credentials or a fragment");
    let url = Url::parse(value).map_err(|_| invalid)?;
    if !schemes.contains(&url.scheme())
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(Error::BadRequest(
            "expected a supported endpoint URL without credentials or a fragment",
        ));
    }
    Ok(url.into())
}

fn unique<T: Eq + Hash>(values: impl IntoIterator<Item = T>, message: &'static str) -> Result<()> {
    let mut seen = HashSet::new();
    for value in values {
        if !seen.insert(value) {
            return Err(Error::BadRequest(message));
        }
    }
    Ok(())
}

/// Names the app instance that sent an admin request (lowercase for header lookups).
pub(super) const REPLICA_ID_HEADER: &str = "vanguard-replica-id";

/// The optional `Vanguard-Replica-Id` header of a write: the instance that made it.
///
/// Absent is allowed, so operators can write without it. A malformed or repeated header
/// answers `400`. On a replica-scoped write (a route with a `{replica}` path segment), a
/// header naming another replica answers `403` during extraction, so declaring this
/// extractor before the body refuses the write before the body is read. The header
/// attributes a write; it is not a credential.
pub(super) struct ReplicaAttribution(Option<Box<str>>);

impl FromRequest for ReplicaAttribution {
    type Error = Error;
    type Future = Ready<Result<Self>>;

    fn from_request(request: &HttpRequest, _: &mut Payload) -> Self::Future {
        std::future::ready(Self::read(request))
    }
}

impl ReplicaAttribution {
    fn read(request: &HttpRequest) -> Result<Self> {
        let invalid = Error::BadRequest("invalid Vanguard-Replica-Id header");
        let mut values = request.headers().get_all(REPLICA_ID_HEADER);
        let attribution = match (values.next(), values.next()) {
            (None, _) => Self(None),
            (Some(value), None) => {
                let value = value.to_str().map_err(|_| invalid)?;
                if !valid_replica_id(value) {
                    return Err(Error::BadRequest("invalid Vanguard-Replica-Id header"));
                }
                Self(Some(value.into()))
            }
            (Some(_), Some(_)) => return Err(invalid),
        };
        // A valid ID has no percent-encoded bytes, so the raw segment equals the decoded
        // path parameter. An invalid one is left for the handler to answer `400`.
        if let Some(replica) = request
            .match_info()
            .get("replica")
            .filter(|replica| valid_replica_id(replica))
        {
            attribution.require(replica)?;
        }
        Ok(attribution)
    }

    /// The header's replica ID, when present.
    pub(super) fn replica(&self) -> Option<&str> {
        self.0.as_deref()
    }

    /// Admits a replica-scoped write: no header, or a header equal to `replica`.
    pub(super) fn require(&self, replica: &str) -> Result<()> {
        match self.replica() {
            Some(header) if header != replica => Err(Error::Forbidden(
                "Vanguard-Replica-Id does not match the replica in the path",
            )),
            _ => Ok(()),
        }
    }
}

/// Advances the revision, commits, and logs `admin.config_changed` with `resource`,
/// `name`, `revision`, and `replica` when the write carried `Vanguard-Replica-Id`.
async fn commit(
    tx: DatabaseTransaction,
    kind: &'static str,
    name: &str,
    attribution: &ReplicaAttribution,
) -> Result<()> {
    let revision = vanguard_postgres::revision::advance(&tx).await?;
    tx.commit().await?;
    // `log` cannot omit a key-value pair inside one call.
    match attribution.replica() {
        Some(replica) => {
            log::info!(event = "admin.config_changed", resource = kind, name = name, revision = revision, replica = replica; "admin configuration changed");
        }
        None => {
            log::info!(event = "admin.config_changed", resource = kind, name = name, revision = revision; "admin configuration changed");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::{DbBackend, QueryTrait};
    use vanguard_postgres::models::replicas;

    /// The replica ID cases shared with the SDK's validator tests.
    fn replica_id_cases() -> (Vec<String>, Vec<String>) {
        let accepted = [
            "01JF3Q8Y6T2N4B7C9D1E5G8H2K",
            "7d4f3c2a-1b0e-4f5d-9c8b-7a6e5d4c3b2a",
            "orders-7d9f8b6c5-x2x4q",
            "web:1",
            "a",
            "...",
        ]
        .into_iter()
        .map(str::to_owned)
        .chain(["a".repeat(128)])
        .collect();
        let rejected = ["", ".", "..", "a b", "a/b", "a%3Ab", "a~b", "ü"]
            .into_iter()
            .map(str::to_owned)
            .chain(["a".repeat(129)])
            .collect();
        (accepted, rejected)
    }

    #[test]
    fn replica_ids_follow_the_shared_case_table() {
        let (accepted, rejected) = replica_id_cases();
        for value in &accepted {
            assert!(valid_replica_id(value), "{value:?} should be accepted");
            assert_eq!(replica_id(value).ok(), Some(value.as_str()));
        }
        for value in &rejected {
            assert!(!valid_replica_id(value), "{value:?} should be rejected");
            assert!(matches!(
                replica_id(value),
                Err(Error::BadRequest("invalid replica ID"))
            ));
        }
    }

    #[test]
    fn page_offsets_accept_replica_ids_with_a_colon() {
        let page = Page {
            size: 1,
            offset: Some(URL_SAFE_NO_PAD.encode("web-a:0")),
        };
        let query = page
            .apply(replicas::Entity::find(), replicas::Column::Id)
            .expect("offset accepted");
        let sql = query.build(DbBackend::Postgres).to_string();
        assert!(sql.contains(r#""id" > 'web-a:0'"#), "{sql}");
    }

    fn attribution(request: actix_web::test::TestRequest) -> Result<ReplicaAttribution> {
        use actix_web::FromRequest;
        ReplicaAttribution::from_request(
            &request.to_http_request(),
            &mut actix_web::dev::Payload::None,
        )
        .into_inner()
    }

    #[test]
    fn attribution_reads_an_optional_replica_header() {
        use actix_web::test::TestRequest;

        let absent = attribution(TestRequest::default()).expect("no header");
        assert_eq!(absent.replica(), None);
        let present =
            attribution(TestRequest::default().insert_header((REPLICA_ID_HEADER, "web-7f9c4:0")))
                .expect("valid header");
        assert_eq!(present.replica(), Some("web-7f9c4:0"));

        for request in [
            TestRequest::default().insert_header((REPLICA_ID_HEADER, "a b")),
            TestRequest::default().insert_header((REPLICA_ID_HEADER, "")),
            TestRequest::default().insert_header((REPLICA_ID_HEADER, "a".repeat(129))),
            TestRequest::default()
                .append_header((REPLICA_ID_HEADER, "web-7f9c4:0"))
                .append_header((REPLICA_ID_HEADER, "web-7f9c4:0")),
        ] {
            assert!(matches!(
                attribution(request),
                Err(Error::BadRequest("invalid Vanguard-Replica-Id header"))
            ));
        }
    }

    #[test]
    fn attribution_requires_the_path_replica_when_present() {
        use actix_web::test::TestRequest;

        let absent = attribution(TestRequest::default()).expect("no header");
        assert!(absent.require("web-7f9c4:0").is_ok());
        let present =
            attribution(TestRequest::default().insert_header((REPLICA_ID_HEADER, "web-7f9c4:0")))
                .expect("valid header");
        assert!(present.require("web-7f9c4:0").is_ok());
        assert!(matches!(
            present.require("web-1b2c3:0"),
            Err(Error::Forbidden(_))
        ));
        // Case-sensitive.
        assert!(present.require("WEB-7F9C4:0").is_err());

        // A replica-scoped route is refused before its body is extracted.
        let scoped = TestRequest::default()
            .param("replica", "web-1b2c3:0")
            .insert_header((REPLICA_ID_HEADER, "web-7f9c4:0"));
        assert!(matches!(attribution(scoped), Err(Error::Forbidden(_))));
        let matching = TestRequest::default()
            .param("replica", "web-7f9c4:0")
            .insert_header((REPLICA_ID_HEADER, "web-7f9c4:0"));
        assert!(attribution(matching).is_ok());
        // An invalid path ID is left for the handler to answer 400.
        let invalid_path = TestRequest::default()
            .param("replica", "a~b")
            .insert_header((REPLICA_ID_HEADER, "web-7f9c4:0"));
        assert!(attribution(invalid_path).is_ok());
    }

    #[test]
    fn forbidden_answers_403() {
        let error = Error::Forbidden("Vanguard-Replica-Id does not match the replica in the path");
        assert_eq!(error.status_code(), StatusCode::FORBIDDEN);
    }
}
