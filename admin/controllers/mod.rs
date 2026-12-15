mod caller_groups;
mod middleware;
mod plugins;
mod proxy_instances;
mod replica_groups;
mod replicas;
mod routes;
mod services;
pub(crate) mod tls;

use actix_web::{
    HttpRequest, HttpResponse, ResponseError, error::JsonPayloadError, http::StatusCode, web,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use sea_orm::{
    AccessMode, ColumnTrait, DatabaseConnection, DatabaseTransaction, DbErr, EntityTrait,
    IsolationLevel, QueryFilter, QueryOrder, QuerySelect, RuntimeErr, SqlErr, TransactionTrait,
    sea_query::Expr,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::json;
use std::{collections::HashSet, hash::Hash};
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
            Self::Conflict(_) => StatusCode::CONFLICT,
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
                .filter(|value| valid_name(value))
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

async fn commit(tx: DatabaseTransaction, kind: &'static str, name: &str) -> Result<()> {
    let revision = vanguard_postgres::revision::advance(&tx).await?;
    tx.commit().await?;
    log::info!(event = "admin.config_changed", resource = kind, name = name, revision = revision; "admin configuration changed");
    Ok(())
}
