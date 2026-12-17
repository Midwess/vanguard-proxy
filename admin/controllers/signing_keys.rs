//! The gateway's public signing keys, for services that verify `Vanguard-Signature`.
//! Admin never reads the private column.

use super::{AdminState, Result};
use actix_web::{HttpResponse, web};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::Serialize;
use serde_json::json;
use vanguard_postgres::signing_keys::{self, PublicSigningKey};

pub(super) fn configure(config: &mut web::ServiceConfig) {
    config.service(web::resource("/signing-keys").route(web::get().to(list)));
}

/// One public key as `GET /signing-keys` and the startup registration response show it.
#[derive(Serialize)]
pub(super) struct PublicKeyView {
    generation: i32,
    algorithm: String,
    /// base64url without padding: 43 characters for ed25519.
    public_key: String,
    /// RFC 3339.
    created_at: String,
}

impl From<PublicSigningKey> for PublicKeyView {
    fn from(key: PublicSigningKey) -> Self {
        Self {
            generation: key.generation,
            algorithm: key.algorithm,
            public_key: URL_SAFE_NO_PAD.encode(&key.public_key),
            created_at: key.created_at.to_rfc3339(),
        }
    }
}

/// Every key that is not retired, by generation; `[]` when there is none.
pub(super) async fn published(db: &impl sea_orm::ConnectionTrait) -> Result<Vec<PublicKeyView>> {
    Ok(signing_keys::public_keys(db)
        .await?
        .into_iter()
        .map(PublicKeyView::from)
        .collect())
}

async fn list(state: web::Data<AdminState>) -> Result<HttpResponse> {
    let data = published(&state.db).await?;
    Ok(HttpResponse::Ok().json(json!({ "data": data })))
}
