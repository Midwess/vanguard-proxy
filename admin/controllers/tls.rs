//! Emergency renewal and status for managed TLS certificates. Registered only when
//! `VANGUARD_TLS_DOMAINS` turns maintenance on; domains themselves come only from that
//! variable.

use super::{AdminState, Result};
use actix_web::{HttpResponse, web};
use serde_json::json;
use std::sync::Arc;
use tokio::sync::Notify;
use vanguard_postgres::managed_tls::{self, RenewalRequest};

/// Wakes the maintenance loop for an immediate pass.
#[derive(Clone)]
pub(crate) struct Wake(pub(crate) Arc<Notify>);

pub(crate) fn configure(config: &mut web::ServiceConfig, wake: Wake) {
    config
        .app_data(web::Data::new(wake))
        .service(web::resource("/tls/domains").route(web::get().to(list)))
        .service(web::resource("/tls/renew").route(web::post().to(renew_all)))
        .service(web::resource("/tls/domains/{domain}/renew").route(web::post().to(renew_one)));
}

async fn list(state: web::Data<AdminState>) -> Result<HttpResponse> {
    let data: Vec<_> = managed_tls::status(&state.db)
        .await?
        .into_iter()
        .map(|status| {
            json!({
                "domain": status.domain,
                "listed": status.listed,
                "status": status.status,
                "failures": status.failures,
                "last_error": status.last_error,
                "next_attempt_at": status.next_attempt_at.to_rfc3339(),
                "issuing": status.issuing,
                "renew_requested": status.renew_requested,
                "not_after": status.not_after.map(|time| time.to_rfc3339()),
            })
        })
        .collect();
    Ok(HttpResponse::Ok().json(json!({"data": data})))
}

/// Renews every listed domain whose issuance is not already running.
async fn renew_all(state: web::Data<AdminState>, wake: web::Data<Wake>) -> Result<HttpResponse> {
    let request = managed_tls::request_renewal(&state.db, None)
        .await?
        .unwrap_or_default();
    Ok(accepted(&wake, request))
}

async fn renew_one(
    state: web::Data<AdminState>,
    wake: web::Data<Wake>,
    domain: web::Path<String>,
) -> Result<HttpResponse> {
    let domain = domain.trim_end_matches('.').to_ascii_lowercase();
    let Some(request) = managed_tls::request_renewal(&state.db, Some(&domain)).await? else {
        return Ok(HttpResponse::NotFound()
            .json(json!({"message": format!("{domain} is not a managed domain")})));
    };
    if request.accepted.is_empty() {
        return Ok(HttpResponse::Conflict()
            .json(json!({"message": format!("renewal of {domain} is already running")})));
    }
    Ok(accepted(&wake, request))
}

fn accepted(wake: &Wake, request: RenewalRequest) -> HttpResponse {
    if !request.accepted.is_empty() {
        log::warn!(event = "tls.renewal_requested", domains:? = request.accepted; "emergency certificate renewal requested");
        wake.0.notify_one();
    }
    HttpResponse::Accepted().json(json!({"accepted": request.accepted, "running": request.running}))
}
