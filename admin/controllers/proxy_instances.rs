//! Live proxy instances, for SDK clients that choose an instance by region.

use super::{AdminState, Error, Result};
use actix_web::{
    HttpRequest, HttpResponse,
    http::header::{self, HeaderValue},
    web,
};
use serde::{Deserialize, Serialize};
use std::hash::{DefaultHasher, Hash, Hasher};

pub(super) fn configure(config: &mut web::ServiceConfig) {
    config.service(web::resource("/proxy-instances").route(web::get().to(list)));
}

#[derive(Deserialize)]
struct Filter {
    region: Option<String>,
}

#[derive(Serialize, Hash)]
struct ProxyInstance {
    id: String,
    region: String,
    address: String,
    http_port: i32,
    https_port: Option<i32>,
    started_at: String,
}

#[derive(Serialize)]
struct Instances {
    data: Vec<ProxyInstance>,
}

/// Every live instance, or those in `region`. The list is not paged: it holds one row
/// per running proxy. Its `ETag` changes only when the membership or an address does,
/// not on heartbeats, so clients polling with `If-None-Match` mostly get `304`.
async fn list(
    state: web::Data<AdminState>,
    request: HttpRequest,
    filter: web::Query<Filter>,
) -> Result<HttpResponse> {
    let region = filter.region.as_deref();
    if region.is_some_and(|region| region.is_empty() || region.len() > 128) {
        return Err(Error::BadRequest("region must be 1 to 128 characters"));
    }
    let data: Vec<ProxyInstance> = vanguard_postgres::instances::live(&state.db, region)
        .await?
        .into_iter()
        .map(|row| ProxyInstance {
            id: row.id,
            region: row.region,
            address: row.address,
            http_port: row.http_port,
            https_port: row.https_port,
            started_at: row.started_at.to_rfc3339(),
        })
        .collect();
    let tag = entity_tag(&data);
    if request
        .headers()
        .get(header::IF_NONE_MATCH)
        .is_some_and(|value| matches(value, &tag))
    {
        return Ok(HttpResponse::NotModified()
            .insert_header((header::ETAG, tag))
            .finish());
    }
    Ok(HttpResponse::Ok()
        .insert_header((header::ETAG, tag))
        .insert_header((header::CACHE_CONTROL, "no-cache"))
        .json(Instances { data }))
}

fn entity_tag(instances: &[ProxyInstance]) -> String {
    let mut hasher = DefaultHasher::new();
    instances.hash(&mut hasher);
    format!("\"{:016x}\"", hasher.finish())
}

/// `If-None-Match` matches on `*` or on any listed tag, weak or strong (RFC 9110 §13.1.2).
fn matches(value: &HeaderValue, tag: &str) -> bool {
    value.to_str().is_ok_and(|value| {
        value.split(',').map(str::trim).any(|candidate| {
            candidate == "*" || candidate.strip_prefix("W/").unwrap_or(candidate) == tag
        })
    })
}
