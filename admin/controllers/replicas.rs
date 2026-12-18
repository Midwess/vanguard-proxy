use super::{
    AdminState, Error, Page, ReplicaAttribution, Result, commit, name, patch, replica_id,
    rules::RulesInput, services, signing_keys, unique, versions,
};
use actix_web::{HttpRequest, HttpResponse, web};
use sea_orm::{
    ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QueryOrder, TransactionTrait,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{net::IpAddr, num::NonZeroU16};
use vanguard_postgres::{
    models::{replicas, services as service_model},
    replicas::{
        self as store, ReadinessProbe, ReplicaAddress, ReplicaAddressError, ReplicaRegistration,
        ReplicaStatus,
    },
};

pub(super) fn configure(config: &mut web::ServiceConfig) {
    config
        .service(web::resource("/services/{service}/replicas").route(web::get().to(list)))
        .service(
            web::resource("/services/{service}/replicas/{replica}")
                .route(web::get().to(get))
                .route(web::put().to(register))
                .route(web::patch().to(update))
                .route(web::delete().to(delete)),
        )
        .service(
            web::resource("/services/{service}/replicas/{replica}/readiness")
                .route(web::get().to(readiness)),
        )
        .service(
            web::resource("/replicas/{replica}")
                .route(web::get().to(registrations))
                .route(web::delete().to(deregister)),
        );
}

/// A replica's destination, weight and replica groups (by name).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplicaInput {
    detect_ip: Option<bool>,
    url: Option<String>,
    port: Option<NonZeroU16>,
    protocol: Option<String>,
    #[serde(default = "default_weight")]
    weight: i32,
    groups: Vec<String>,
    #[serde(default)]
    /// Optional safe HTTP readiness path, probed without forwarding application traffic.
    readiness_path: Option<String>,
}

fn default_weight() -> i32 {
    1
}

/// A startup registration: the service version the replica runs, the version's complete
/// rules, and the replica itself.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RegistrationInput {
    version: String,
    rules: RulesInput,
    replica: ReplicaInput,
}

fn view(replica: replicas::Model) -> Value {
    let ip = replica.ip.map(|ip| ip.ip());
    let address = ReplicaAddress::from_stored(ip, &replica.url).ok();
    json!({"id": replica.id, "ip": ip.map(|ip| ip.to_string()), "url": replica.url,
        "port": address.as_ref().map(ReplicaAddress::port), "protocol": address.as_ref().map(ReplicaAddress::protocol),
        "detect_ip": ip.is_some(), "weight": replica.weight, "groups": replica.groups,
        "version": replica.version, "status": replica.status, "rules_hash": replica.rules_hash,
        "readiness_path": replica.readiness_path})
}

fn readiness_view(state: &AdminState, replica: &replicas::Model) -> Value {
    let Some(probe) = ReadinessProbe::of(replica) else {
        return json!({"state": "not_configured"});
    };
    if replica.status != ReplicaStatus::Current.as_str() {
        return json!({"state": "ineligible", "path": probe.path});
    }
    let Some(observation) = state.readiness.as_ref().and_then(|lookup| lookup(&probe)) else {
        let reason = state.readiness.is_none().then_some("no_probe_runner");
        return json!({"state": "pending", "path": probe.path, "reason": reason});
    };
    json!({
        "state": if observation.ready { "ready" } else { "unready" },
        "path": probe.path,
        "address": observation.address,
        "reason": observation.reason,
        "checked_at_ms": observation.checked_at_ms,
    })
}

async fn readiness(
    state: web::Data<AdminState>,
    path: web::Path<(String, String)>,
) -> Result<HttpResponse> {
    let (service, replica) = path.into_inner();
    replica_id(&replica)?;
    let tx = state.snapshot().await?;
    let service = services::find(&tx, &service).await?;
    let replica = load(&tx, &service.id, &replica).await?;
    tx.commit().await?;
    Ok(HttpResponse::Ok().json(json!({
        "status": replica.status,
        "gateway_id": state.gateway_details.id,
        "readiness": readiness_view(&state, &replica),
    })))
}

async fn find(db: &impl ConnectionTrait, service_id: &str, replica: &str) -> Result<Value> {
    Ok(view(load(db, service_id, replica).await?))
}

async fn load(
    db: &impl ConnectionTrait,
    service_id: &str,
    replica: &str,
) -> Result<replicas::Model> {
    replicas::Entity::find_by_id((service_id.to_owned(), replica.to_owned()))
        .one(db)
        .await?
        .ok_or(Error::NotFound("replica"))
}

async fn list(
    state: web::Data<AdminState>,
    path: web::Path<String>,
    req: HttpRequest,
    page: web::Query<Page>,
) -> Result<HttpResponse> {
    let tx = state.snapshot().await?;
    let service = services::find(&tx, &path).await?;
    let replicas = page
        .apply(
            replicas::Entity::find().filter(replicas::Column::ServiceId.eq(&service.id)),
            replicas::Column::Id,
        )?
        .all(&tx)
        .await?;
    tx.commit().await?;
    Ok(page.response(&req, replicas, |row| &row.id, view))
}

async fn get(
    state: web::Data<AdminState>,
    path: web::Path<(String, String)>,
) -> Result<HttpResponse> {
    let (service, replica) = path.into_inner();
    replica_id(&replica)?;
    let tx = state.snapshot().await?;
    let service = services::find(&tx, &service).await?;
    let replica = load(&tx, &service.id, &replica).await?;
    tx.commit().await?;
    let readiness = readiness_view(&state, &replica);
    let mut response = view(replica);
    response["readiness"] = readiness;
    Ok(HttpResponse::Ok().json(response))
}

/// Startup registration: one call per service at every start, applied in one transaction
/// under the service row lock. Creates the service if it is missing.
///
/// Replica-scoped writes declare `ReplicaAttribution` before the body, so a header naming
/// another replica answers 403 before the body is read.
async fn register(
    state: web::Data<AdminState>,
    path: web::Path<(String, String)>,
    request: HttpRequest,
    attribution: ReplicaAttribution,
    body: web::Json<RegistrationInput>,
) -> Result<HttpResponse> {
    let (service, replica) = path.into_inner();
    name(&service)?;
    replica_id(&replica)?;
    attribution.require(&replica)?;
    // Everything is validated before the transaction, so a refused body changes nothing.
    let RegistrationInput {
        version,
        rules,
        replica: input,
    } = body.into_inner();
    let version = versions::ServiceVersion::parse(&version)?;
    let omitted_hosts = rules.omitted_preserve_hosts();
    let mut rules = rules.into_rules()?;
    let declared = rules.group_names();
    if let Some(group) = input
        .groups
        .iter()
        .find(|group| !declared.contains(group.as_str()))
    {
        return Err(Error::InvalidInput(format!(
            "replica group {group} is not declared by any route or provided middleware"
        )));
    }
    let address = address(&request, &input)?;
    let stored_version = version.as_str();

    let tx = state.db.begin().await?;
    let service = services::lock_or_create(&tx, &service).await?;
    let name = service.name.clone();
    let service_id = service.id.clone();
    if !omitted_hosts.is_empty()
        && let Some(previous) = versions::rules_of(&tx, &service_id, &version).await?
    {
        for route in rules
            .routes
            .iter_mut()
            .filter(|route| omitted_hosts.contains(&route.name))
        {
            if let Some(stored) = previous
                .routes
                .iter()
                .find(|stored| stored.name == route.name)
            {
                route.preserve_host = stored.preserve_host;
            }
        }
    }
    let hash = rules.hash();
    let registration = registration(&replica, address, &input, &stored_version, hash.as_str())?;
    let registered = versions::register(
        &tx,
        service,
        version,
        &rules,
        &hash,
        registration,
        state.development,
    )
    .await?;
    // Read in the same transaction, so the response names only keys it could see.
    let keys = signing_keys::published(&tx).await?;
    let stored = load(&tx, &service_id, &replica).await?;
    commit(tx, "replica", &replica, &attribution).await?;
    registered.log(&name, &replica);
    let mut view = registered.view();
    view["gateway"] = json!(&state.gateway_details);
    view["readiness"] = readiness_view(&state, &stored);
    view["endpoint"] = json!({"url": stored.url, "ip": stored.ip.map(|ip| ip.ip())});
    view["signing_keys"] = serde_json::to_value(keys).map_err(|_| Error::Storage)?;
    Ok(HttpResponse::Ok().json(view))
}

fn address(request: &HttpRequest, input: &ReplicaInput) -> Result<ReplicaAddress> {
    ReplicaAddress::from_registration(
        observed_ip(request)?,
        input.detect_ip,
        input.url.as_deref(),
        input.port,
        input.protocol.as_deref(),
    )
    .map_err(address_error)
}

fn registration<'a>(
    replica: &'a str,
    address: ReplicaAddress,
    input: &'a ReplicaInput,
    version: &'a str,
    rules_hash: &'a str,
) -> Result<ReplicaRegistration<'a>> {
    if input.weight <= 0 {
        return Err(Error::BadRequest("replica weight must be positive"));
    }
    unique(input.groups.iter(), "duplicate replica group name")?;
    if let Some(path) = &input.readiness_path {
        if !path.starts_with('/')
            || path.contains(['?', '#'])
            || path.len() > 256
            || path.starts_with("/_vanguard")
            || path.parse::<hyper::http::uri::PathAndQuery>().is_err()
        {
            return Err(Error::BadRequest(
                "readiness_path must be an absolute path without query or fragment, at most 256 bytes",
            ));
        }
        if matches!(address.protocol(), "grpc" | "grpcs") && path != "/grpc.health.v1.Health/Check"
        {
            return Err(Error::BadRequest(
                "gRPC readiness_path must be /grpc.health.v1.Health/Check",
            ));
        }
    }
    for group in &input.groups {
        name(group)?;
    }

    Ok(ReplicaRegistration {
        id: replica_id(replica)?,
        address,
        weight: input.weight,
        groups: &input.groups,
        version,
        rules_hash,
        readiness_path: input.readiness_path.as_deref(),
    })
}

fn address_error(error: ReplicaAddressError) -> Error {
    Error::BadRequest(match error {
        ReplicaAddressError::UrlRequiresOptOut => "set detect_ip=false to register a URL",
        ReplicaAddressError::MissingUrl => "url is required when detect_ip is false",
        ReplicaAddressError::MissingPort => "port is required for an IP-detected replica",
        ReplicaAddressError::InvalidUrl => "invalid replica URL",
        ReplicaAddressError::PortRequiresIp => "set the port in the URL for URL-backed replicas",
        ReplicaAddressError::ProtocolRequiresIp => {
            "set the protocol in the URL for URL-backed replicas"
        }
    })
}

fn observed_ip(request: &HttpRequest) -> Result<IpAddr> {
    request
        .peer_addr()
        .map(|peer| peer.ip().to_canonical())
        .ok_or(Error::BadRequest(
            "replica registration requires a socket peer",
        ))
}

/// Changes replica fields: destination, weight and groups (by name). The version and
/// rules hash come only from startup registration, so `version` is refused. Group names
/// are checked for syntax only; names the current version does not declare join nothing.
async fn update(
    state: web::Data<AdminState>,
    path: web::Path<(String, String)>,
    request: HttpRequest,
    attribution: ReplicaAttribution,
    body: web::Json<serde_json::Map<String, Value>>,
) -> Result<HttpResponse> {
    let (service, replica) = path.into_inner();
    replica_id(&replica)?;
    attribution.require(&replica)?;
    let fields = body.into_inner();
    if fields
        .get("detect_ip")
        .is_some_and(|value| !value.is_boolean())
    {
        return Err(Error::BadRequest("detect_ip must be a boolean"));
    }
    let tx = state.db.begin().await?;
    let service = services::lock(&tx, &service).await?;
    let existing = load(&tx, &service.id, &replica).await?;
    let ip = existing.ip.map(|ip| ip.ip());
    let stored = ReplicaAddress::from_stored(ip, &existing.url).map_err(|_| Error::Storage)?;
    let detected = ip.is_some();
    let detect_override = fields.get("detect_ip").and_then(Value::as_bool);
    let detect_ip = detect_override.unwrap_or(detected);
    let replace_endpoint = fields.contains_key("detect_ip")
        || fields.contains_key("url")
        || fields.contains_key("protocol");
    let change_port = fields.contains_key("port");
    let input: ReplicaInput = patch(
        json!({"detect_ip":detect_ip,"url":(!detected && !detect_ip).then_some(existing.url),
            "port":(detected && detect_ip).then(|| stored.port()),
            "protocol":(detected && detect_ip).then(|| stored.protocol()),
            "weight":existing.weight,"groups":existing.groups,"readiness_path":existing.readiness_path}),
        fields,
    )?;
    let address = if replace_endpoint {
        let ip = match (ip, detect_override) {
            (Some(ip), None) => ip,
            _ => observed_ip(&request)?,
        };
        ReplicaAddress::from_registration(
            ip,
            input.detect_ip,
            input.url.as_deref(),
            input.port,
            input.protocol.as_deref(),
        )
        .map_err(address_error)?
    } else if change_port {
        let port = input
            .port
            .ok_or_else(|| address_error(ReplicaAddressError::MissingPort))?;
        stored.with_port(port).map_err(address_error)?
    } else {
        stored
    };
    store::register(
        &tx,
        &service.id,
        registration(
            &replica,
            address,
            &input,
            &existing.version,
            &existing.rules_hash,
        )?,
    )
    .await?;
    store::rebuild_memberships(&tx, &service.id, Some(&replica)).await?;
    let response = find(&tx, &service.id, &replica).await?;
    commit(tx, "replica", &replica, &attribution).await?;
    Ok(HttpResponse::Ok().json(response))
}

async fn delete(
    state: web::Data<AdminState>,
    path: web::Path<(String, String)>,
    attribution: ReplicaAttribution,
) -> Result<HttpResponse> {
    let (service, replica) = path.into_inner();
    replica_id(&replica)?;
    attribution.require(&replica)?;
    let tx = state.db.begin().await?;
    let service = services::lock(&tx, &service).await?;
    if store::delete(&tx, &service.id, &replica).await? {
        commit(tx, "replica", &replica, &attribution).await?;
    } else {
        tx.rollback().await?;
    }
    Ok(HttpResponse::NoContent().finish())
}

/// Every registration of one instance across services, ordered by service name.
async fn registrations(
    state: web::Data<AdminState>,
    path: web::Path<String>,
) -> Result<HttpResponse> {
    let replica = path.into_inner();
    replica_id(&replica)?;
    let tx = state.snapshot().await?;
    let rows = replicas::Entity::find()
        .filter(replicas::Column::Id.eq(&replica))
        .find_also_related(service_model::Entity)
        .order_by_asc(service_model::Column::Name)
        .all(&tx)
        .await?;
    if rows.is_empty() {
        tx.rollback().await?;
        return Err(Error::NotFound("replica"));
    }
    tx.commit().await?;
    let registrations = rows
        .into_iter()
        .map(|(model, service)| {
            let service = service.ok_or(Error::Storage)?;
            let mut registration = view(model);
            registration["service"] = json!(service.name);
            registration["service_id"] = json!(service.id);
            Ok(registration)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(HttpResponse::Ok().json(json!({"id": replica, "registrations": registrations})))
}

/// Removes an instance from every service in one transaction and one revision.
async fn deregister(
    state: web::Data<AdminState>,
    path: web::Path<String>,
    attribution: ReplicaAttribution,
) -> Result<HttpResponse> {
    let replica = path.into_inner();
    replica_id(&replica)?;
    attribution.require(&replica)?;
    let tx = state.db.begin().await?;
    let hosting = services::lock_hosting(&tx, &replica)
        .await?
        .into_iter()
        .map(|service| service.id)
        .collect::<Vec<_>>();
    if store::deregister(&tx, &replica, &hosting).await? == 0 {
        tx.rollback().await?;
        return Err(Error::NotFound("replica"));
    }
    commit(tx, "replica", &replica, &attribution).await?;
    Ok(HttpResponse::NoContent().finish())
}
