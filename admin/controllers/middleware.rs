//! A service's middleware binding: where Vanguard sends the callback, how long it waits,
//! which request headers it copies, and the secret it signs callbacks with.
//!
//! The secret is write-only. A binding created without one gets 32 random bytes, returned
//! in that response only; `POST .../middleware/secret` rotates it the same way. Callers
//! that run several middleware instances behind one callback URL supply their own.

use super::{AdminState, Error, ReplicaAttribution, Result, commit, endpoint, services};
use actix_web::{HttpResponse, http::header::HeaderName, web};
use sea_orm::{ActiveModelTrait, EntityTrait, Set, TransactionTrait};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeSet;
use vanguard_postgres::models::middleware_bindings;

const DEFAULT_TIMEOUT_MS: i32 = 1_000;
const MAX_TIMEOUT_MS: i32 = 600_000;
const SECRET_BYTES: usize = 32;
const MAX_FORWARD_HEADERS: usize = 32;

pub(super) fn configure(config: &mut web::ServiceConfig) {
    config
        .service(
            web::resource("/services/{service}/middleware")
                .route(web::get().to(get))
                .route(web::put().to(put))
                .route(web::patch().to(update))
                .route(web::delete().to(delete)),
        )
        .service(
            web::resource("/services/{service}/middleware/secret").route(web::post().to(rotate)),
        );
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BindingInput {
    callback_url: String,
    #[serde(default = "default_timeout")]
    timeout_ms: i32,
    #[serde(default)]
    forward_headers: Vec<String>,
    /// Hex for at least 32 bytes. Never returned.
    signing_secret: Option<String>,
}

fn default_timeout() -> i32 {
    DEFAULT_TIMEOUT_MS
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BindingPatch {
    callback_url: Option<String>,
    timeout_ms: Option<i32>,
    forward_headers: Option<Vec<String>>,
}

async fn get(state: web::Data<AdminState>, path: web::Path<String>) -> Result<HttpResponse> {
    let service = services::find(&state.db, &path).await?;
    let binding = middleware_bindings::Entity::find_by_id(service.id)
        .one(&state.db)
        .await?
        .ok_or(Error::NotFound("middleware binding"))?;
    Ok(HttpResponse::Ok().json(view(&binding, None)))
}

async fn put(
    state: web::Data<AdminState>,
    path: web::Path<String>,
    attribution: ReplicaAttribution,
    body: web::Json<BindingInput>,
) -> Result<HttpResponse> {
    let input = body.into_inner();
    let callback_url = endpoint(&input.callback_url, &["http", "https"])?;
    let timeout_ms = timeout(input.timeout_ms)?;
    let forward_headers = header_names(input.forward_headers)?;
    let supplied = input.signing_secret.as_deref().map(secret).transpose()?;

    let tx = state.db.begin().await?;
    let service = services::lock(&tx, &path).await?;
    let existing = middleware_bindings::Entity::find_by_id(service.id.clone())
        .one(&tx)
        .await?;
    // Keep the stored secret unless the caller supplies one; generate it only when there
    // is none, and only then return it.
    let generated = match (&supplied, &existing) {
        (None, Some(binding)) if binding.signing_secret.is_some() => None,
        (None, _) => Some(generate_secret()?),
        (Some(_), _) => None,
    };
    let secret = supplied.or_else(|| generated.clone());
    let binding = match existing {
        Some(binding) => {
            let mut model: middleware_bindings::ActiveModel = binding.into();
            model.callback_url = Set(callback_url);
            model.timeout_ms = Set(timeout_ms);
            model.forward_headers = Set(forward_headers);
            if let Some(secret) = secret {
                model.signing_secret = Set(Some(secret));
            }
            model.update(&tx).await?
        }
        None => {
            middleware_bindings::ActiveModel {
                service_id: Set(service.id),
                callback_url: Set(callback_url),
                signing_secret: Set(secret),
                timeout_ms: Set(timeout_ms),
                forward_headers: Set(forward_headers),
            }
            .insert(&tx)
            .await?
        }
    };
    commit(tx, "middleware", &path, &attribution).await?;
    Ok(HttpResponse::Ok().json(view(&binding, generated.as_deref())))
}

async fn update(
    state: web::Data<AdminState>,
    path: web::Path<String>,
    attribution: ReplicaAttribution,
    body: web::Json<BindingPatch>,
) -> Result<HttpResponse> {
    let patch = body.into_inner();
    let tx = state.db.begin().await?;
    let service = services::lock(&tx, &path).await?;
    let binding = middleware_bindings::Entity::find_by_id(service.id)
        .one(&tx)
        .await?
        .ok_or(Error::NotFound("middleware binding"))?;
    let mut model: middleware_bindings::ActiveModel = binding.into();
    if let Some(url) = patch.callback_url {
        model.callback_url = Set(endpoint(&url, &["http", "https"])?);
    }
    if let Some(timeout_ms) = patch.timeout_ms {
        model.timeout_ms = Set(timeout(timeout_ms)?);
    }
    if let Some(names) = patch.forward_headers {
        model.forward_headers = Set(header_names(names)?);
    }
    let binding = model.update(&tx).await?;
    commit(tx, "middleware", &path, &attribution).await?;
    Ok(HttpResponse::Ok().json(view(&binding, None)))
}

async fn rotate(
    state: web::Data<AdminState>,
    path: web::Path<String>,
    attribution: ReplicaAttribution,
) -> Result<HttpResponse> {
    let tx = state.db.begin().await?;
    let service = services::lock(&tx, &path).await?;
    let binding = middleware_bindings::Entity::find_by_id(service.id)
        .one(&tx)
        .await?
        .ok_or(Error::NotFound("middleware binding"))?;
    let secret = generate_secret()?;
    let mut model: middleware_bindings::ActiveModel = binding.into();
    model.signing_secret = Set(Some(secret.clone()));
    model.update(&tx).await?;
    commit(tx, "middleware", &path, &attribution).await?;
    Ok(HttpResponse::Ok().json(json!({"signing_secret": hex(&secret)})))
}

async fn delete(
    state: web::Data<AdminState>,
    path: web::Path<String>,
    attribution: ReplicaAttribution,
) -> Result<HttpResponse> {
    let tx = state.db.begin().await?;
    let service = services::lock(&tx, &path).await?;
    let result = middleware_bindings::Entity::delete_by_id(service.id)
        .exec(&tx)
        .await?;
    if result.rows_affected != 0 {
        commit(tx, "middleware", &path, &attribution).await?;
    } else {
        tx.rollback().await?;
    }
    Ok(HttpResponse::NoContent().finish())
}

/// The binding's settings, plus the secret only when this response created it.
fn view(binding: &middleware_bindings::Model, new_secret: Option<&[u8]>) -> Value {
    let mut view = json!({
        "callback_url": binding.callback_url,
        "timeout_ms": binding.timeout_ms,
        "forward_headers": binding.forward_headers,
    });
    if let Some(secret) = new_secret {
        view["signing_secret"] = json!(hex(secret));
    }
    view
}

fn timeout(value: i32) -> Result<i32> {
    if (1..=MAX_TIMEOUT_MS).contains(&value) {
        Ok(value)
    } else {
        Err(Error::BadRequest("timeout_ms must be between 1 and 600000"))
    }
}

/// Lowercase, deduplicated, valid header names.
fn header_names(names: Vec<String>) -> Result<Vec<String>> {
    if names.len() > MAX_FORWARD_HEADERS {
        return Err(Error::BadRequest("forward_headers lists too many headers"));
    }
    let mut unique = BTreeSet::new();
    for name in names {
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| Error::BadRequest("forward_headers must be valid header names"))?;
        unique.insert(name.as_str().to_owned());
    }
    Ok(unique.into_iter().collect())
}

fn secret(value: &str) -> Result<Vec<u8>> {
    let invalid = Error::BadRequest("signing_secret must be hex for at least 32 bytes");
    let (pairs, rest) = value.as_bytes().as_chunks::<2>();
    if pairs.len() < SECRET_BYTES || !rest.is_empty() {
        return Err(invalid);
    }
    let digit = |byte: u8| char::from(byte).to_digit(16);
    pairs
        .iter()
        .map(|&[high, low]| u8::try_from(digit(high)? << 4 | digit(low)?).ok())
        .collect::<Option<Vec<u8>>>()
        .ok_or(invalid)
}

fn generate_secret() -> Result<Vec<u8>> {
    let mut secret = vec![0; SECRET_BYTES];
    getrandom::fill(&mut secret).map_err(|_| Error::Unavailable)?;
    Ok(secret)
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut out, byte| {
            let _ = write!(out, "{byte:02x}");
            out
        })
}
