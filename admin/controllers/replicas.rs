use super::{AdminState, Error, Page, Result, commit, id, patch, services, unique};
use actix_web::{HttpRequest, HttpResponse, web};
use sea_orm::{
    ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QueryOrder, TransactionTrait,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::HashMap, net::IpAddr, num::NonZeroU16};
use vanguard_postgres::{
    models::{replica_group_memberships as memberships, replicas},
    replicas::{self as store, ReplicaAddress, ReplicaAddressError, ReplicaRegistration},
};

pub(super) fn configure(config: &mut web::ServiceConfig) {
    config
        .service(
            web::resource("/services/{service}/replicas")
                .route(web::get().to(list))
                .route(web::post().to(create)),
        )
        .service(
            web::resource("/services/{service}/replicas/{replica}")
                .route(web::get().to(get))
                .route(web::put().to(put))
                .route(web::patch().to(update))
                .route(web::delete().to(delete)),
        );
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplicaInput {
    detect_ip: Option<bool>,
    url: Option<String>,
    port: Option<NonZeroU16>,
    protocol: Option<String>,
    #[serde(default = "default_weight")]
    weight: i32,
    group_ids: Vec<String>,
}

#[derive(Deserialize)]
struct NewReplica {
    id: String,
    #[serde(flatten)]
    input: ReplicaInput,
}

fn default_weight() -> i32 {
    1
}

fn view(replica: replicas::Model, group_ids: Vec<String>) -> Value {
    let ip = replica.ip.map(|ip| ip.ip());
    let address = ReplicaAddress::from_stored(ip, &replica.url).ok();
    json!({"id": replica.id, "ip": ip.map(|ip| ip.to_string()), "url": replica.url,
        "port": address.as_ref().map(ReplicaAddress::port), "protocol": address.as_ref().map(ReplicaAddress::protocol),
        "detect_ip": ip.is_some(), "weight": replica.weight, "group_ids": group_ids})
}

async fn find(db: &impl ConnectionTrait, service_id: &str, replica: &str) -> Result<Value> {
    let (model, group_ids) = load(db, service_id, replica).await?;
    Ok(view(model, group_ids))
}

async fn load(
    db: &impl ConnectionTrait,
    service_id: &str,
    replica: &str,
) -> Result<(replicas::Model, Vec<String>)> {
    let model = replicas::Entity::find_by_id((service_id.to_owned(), replica.to_owned()))
        .one(db)
        .await?
        .ok_or(Error::NotFound("replica"))?;
    let group_ids = memberships::Entity::find()
        .filter(memberships::Column::ServiceId.eq(service_id))
        .filter(memberships::Column::ReplicaId.eq(replica))
        .order_by_asc(memberships::Column::ReplicaGroupId)
        .all(db)
        .await?
        .into_iter()
        .map(|row| row.replica_group_id)
        .collect();
    Ok((model, group_ids))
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
    let mut groups = HashMap::<_, Vec<_>>::new();
    if !replicas.is_empty() {
        for row in memberships::Entity::find()
            .filter(memberships::Column::ServiceId.eq(service.id))
            .filter(
                memberships::Column::ReplicaId
                    .is_in(replicas.iter().map(|replica| replica.id.as_str())),
            )
            .order_by_asc(memberships::Column::ReplicaGroupId)
            .all(&tx)
            .await?
        {
            groups
                .entry(row.replica_id)
                .or_default()
                .push(row.replica_group_id);
        }
    }
    tx.commit().await?;
    Ok(page.response(
        &req,
        replicas,
        |row| &row.id,
        |replica| {
            let group_ids = groups.remove(&replica.id).unwrap_or_default();
            view(replica, group_ids)
        },
    ))
}

async fn get(
    state: web::Data<AdminState>,
    path: web::Path<(String, String)>,
) -> Result<HttpResponse> {
    let (service, replica) = path.into_inner();
    id(&replica)?;
    let tx = state.snapshot().await?;
    let service = services::find(&tx, &service).await?;
    let response = find(&tx, &service.id, &replica).await?;
    tx.commit().await?;
    Ok(HttpResponse::Ok().json(response))
}

async fn put(
    state: web::Data<AdminState>,
    path: web::Path<(String, String)>,
    request: HttpRequest,
    body: web::Json<ReplicaInput>,
) -> Result<HttpResponse> {
    let (service, replica) = path.into_inner();
    Ok(HttpResponse::Ok().json(
        write(
            &state,
            &request,
            &service,
            &replica,
            body.into_inner(),
            false,
        )
        .await?,
    ))
}

async fn create(
    state: web::Data<AdminState>,
    path: web::Path<String>,
    request: HttpRequest,
    body: web::Json<NewReplica>,
) -> Result<HttpResponse> {
    let body = body.into_inner();
    Ok(HttpResponse::Created()
        .json(write(&state, &request, &path, &body.id, body.input, true).await?))
}

fn registration<'a>(
    replica: &str,
    address: ReplicaAddress,
    input: &'a ReplicaInput,
) -> Result<ReplicaRegistration<'a>> {
    if input.weight <= 0 {
        return Err(Error::BadRequest("replica weight must be positive"));
    }
    unique(input.group_ids.iter(), "duplicate replica group ID")?;
    for group in &input.group_ids {
        id(group)?;
    }

    Ok(ReplicaRegistration {
        id: id(replica)?,
        address,
        weight: input.weight,
        group_ids: &input.group_ids,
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

async fn write(
    state: &AdminState,
    request: &HttpRequest,
    service: &str,
    replica: &str,
    input: ReplicaInput,
    create: bool,
) -> Result<Value> {
    let address = ReplicaAddress::from_registration(
        observed_ip(request)?,
        input.detect_ip,
        input.url.as_deref(),
        input.port,
        input.protocol.as_deref(),
    )
    .map_err(address_error)?;
    let registration = registration(replica, address, &input)?;
    let tx = state.db.begin().await?;
    let service = services::lock(&tx, service).await?;
    if create {
        store::create(&tx, &service.id, registration).await?;
    } else {
        store::register(&tx, &service.id, registration).await?;
    }
    let response = find(&tx, &service.id, replica).await?;
    commit(tx, "replica", replica).await?;
    Ok(response)
}

async fn update(
    state: web::Data<AdminState>,
    path: web::Path<(String, String)>,
    request: HttpRequest,
    body: web::Json<serde_json::Map<String, Value>>,
) -> Result<HttpResponse> {
    let (service, replica) = path.into_inner();
    id(&replica)?;
    let fields = body.into_inner();
    if fields
        .get("detect_ip")
        .is_some_and(|value| !value.is_boolean())
    {
        return Err(Error::BadRequest("detect_ip must be a boolean"));
    }
    let tx = state.db.begin().await?;
    let service = services::lock(&tx, &service).await?;
    let (existing, group_ids) = load(&tx, &service.id, &replica).await?;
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
            "weight":existing.weight,"group_ids":group_ids}),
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
    store::register(&tx, &service.id, registration(&replica, address, &input)?).await?;
    let response = find(&tx, &service.id, &replica).await?;
    commit(tx, "replica", &replica).await?;
    Ok(HttpResponse::Ok().json(response))
}

async fn delete(
    state: web::Data<AdminState>,
    path: web::Path<(String, String)>,
) -> Result<HttpResponse> {
    let (service, replica) = path.into_inner();
    let replica_id = id(&replica)?;
    let tx = state.db.begin().await?;
    let service = services::lock(&tx, &service).await?;
    if store::delete(&tx, &service.id, replica_id).await? {
        commit(tx, "replica", &replica).await?;
    } else {
        tx.rollback().await?;
    }
    Ok(HttpResponse::NoContent().finish())
}
