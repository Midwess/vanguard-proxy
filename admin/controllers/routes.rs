use super::{
    AdminState, Error, Page, ReplicaAttribution, Result, commit, id, name, patch, replica_groups,
    select_name_or_id, services, unique,
};
use actix_web::{
    HttpRequest, HttpResponse,
    http::{
        Method,
        header::{HeaderName, HeaderValue},
        uri::Authority,
    },
    web,
};
use sea_orm::{
    ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QueryOrder, Set, TransactionTrait,
    sea_query::OnConflict,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use vanguard_postgres::{
    models::{replica_groups as groups, routes},
    new_id,
};

pub(super) fn configure(config: &mut web::ServiceConfig) {
    config
        .service(
            web::resource("/services/{service}/routes")
                .route(web::get().to(list))
                .route(web::post().to(create)),
        )
        .service(
            web::resource("/services/{service}/routes/{route}")
                .route(web::get().to(get))
                .route(web::put().to(put))
                .route(web::patch().to(update))
                .route(web::delete().to(delete)),
        );
}

#[derive(Deserialize)]
pub(super) struct NamedRoute {
    name: String,
    #[serde(flatten)]
    input: RouteInput,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RouteInput {
    #[serde(default)]
    priority: i32,
    host: Option<String>,
    path_prefix: Option<String>,
    #[serde(default)]
    methods: Vec<String>,
    #[serde(default)]
    headers: BTreeMap<String, Vec<String>>,
    caller_group_id: Option<String>,
    replica_groups: Option<Vec<replica_groups::NamedGroup>>,
    /// Remove the matched `path_prefix` before forwarding.
    #[serde(default)]
    strip_path: bool,
    /// Forward the client's `Host` instead of the replica's authority.
    #[serde(default)]
    preserve_host: bool,
    /// Listeners the route accepts; empty accepts every listener.
    #[serde(default)]
    listeners: Vec<String>,
    /// A leading part of `path_prefix` to remove instead of all of it (Kong strips the part
    /// of a regex path before its capture group).
    strip_prefix: Option<String>,
}

/// Listener names a route can be restricted to.
const LISTENERS: [&str; 2] = ["proxy", "proxy_tls"];

impl RouteInput {
    fn validate(&self) -> Result<()> {
        if let Some(host) = &self.host {
            host.parse::<Authority>()
                .map_err(|_| Error::BadRequest("invalid route host"))?;
            if host.contains('@') {
                return Err(Error::BadRequest("invalid route host"));
            }
        }
        if let Some(path) = &self.path_prefix
            && (!path.starts_with('/')
                || path.contains(['?', '#'])
                || path.bytes().any(|b| b.is_ascii_control() || b == b' '))
        {
            return Err(Error::BadRequest(
                "path_prefix must be an absolute path without a query or fragment",
            ));
        }
        for method in &self.methods {
            Method::from_bytes(method.as_bytes())
                .map_err(|_| Error::BadRequest("invalid route method"))?;
        }
        for (header, values) in &self.headers {
            HeaderName::from_bytes(header.as_bytes())
                .map_err(|_| Error::BadRequest("invalid matching header name"))?;
            if values.is_empty() {
                return Err(Error::BadRequest(
                    "matching headers must have at least one value",
                ));
            }
            for value in values {
                HeaderValue::from_str(value)
                    .map_err(|_| Error::BadRequest("invalid matching header value"))?;
            }
        }
        if let Some(group) = &self.caller_group_id {
            id(group)?;
        }
        if self
            .listeners
            .iter()
            .any(|listener| !LISTENERS.contains(&listener.as_str()))
        {
            return Err(Error::BadRequest("listeners must be proxy or proxy_tls"));
        }
        unique(self.listeners.iter(), "duplicate listener")?;
        if let Some(strip) = &self.strip_prefix {
            if self.strip_path {
                return Err(Error::BadRequest(
                    "use either strip_path or strip_prefix, not both",
                ));
            }
            let covered = self
                .path_prefix
                .as_deref()
                .is_some_and(|prefix| prefix.starts_with(strip.as_str()));
            if !strip.starts_with('/') || strip.len() < 2 || !covered {
                return Err(Error::BadRequest(
                    "strip_prefix must be a leading part of path_prefix",
                ));
            }
        }
        replica_groups::validate_list(self.replica_groups.as_deref().unwrap_or_default())
    }
}

pub(super) fn validate_list(input: &[NamedRoute]) -> Result<()> {
    unique(
        input.iter().map(|route| &route.name),
        "duplicate route name",
    )?;
    for route in input {
        name(&route.name)?;
        route.input.validate()?;
    }
    Ok(())
}

fn query(service_id: &str) -> sea_orm::Select<routes::Entity> {
    routes::Entity::find().filter(routes::Column::ServiceId.eq(service_id))
}

pub(super) async fn find(
    db: &impl ConnectionTrait,
    service_id: &str,
    name: &str,
) -> Result<routes::Model> {
    query(service_id)
        .filter(select_name_or_id(
            name,
            routes::Column::Name,
            routes::Column::Id,
        ))
        .one(db)
        .await?
        .ok_or(Error::NotFound("route"))
}

pub(super) async fn replace(
    db: &impl ConnectionTrait,
    service_id: &str,
    desired: Vec<NamedRoute>,
) -> Result<()> {
    let names = desired
        .iter()
        .map(|route| route.name.clone())
        .collect::<Vec<_>>();
    let mut removed =
        routes::Entity::delete_many().filter(routes::Column::ServiceId.eq(service_id));
    if !names.is_empty() {
        removed = removed.filter(routes::Column::Name.is_not_in(names));
    }
    removed.exec(db).await?;
    for route in desired {
        save(db, service_id, route.name, route.input, Write::Replace).await?;
    }
    Ok(())
}

enum Write {
    Create,
    Replace,
    Patch,
}

async fn save(
    db: &impl ConnectionTrait,
    service_id: &str,
    name: String,
    input: RouteInput,
    write: Write,
) -> Result<routes::Model> {
    use routes::Column;
    let mut insert = routes::Entity::insert(routes::ActiveModel {
        id: Set(new_id()),
        service_id: Set(service_id.to_owned()),
        name: Set(name),
        priority: Set(input.priority),
        host: Set(input.host),
        path_prefix: Set(input.path_prefix),
        methods: Set(input.methods),
        headers: Set(json!(input.headers)),
        caller_group_id: Set(input.caller_group_id),
        strip_path: Set(input.strip_path),
        preserve_host: Set(input.preserve_host),
        listeners: Set(input.listeners),
        strip_prefix: Set(input.strip_prefix),
    });
    if !matches!(write, Write::Create) {
        insert = insert.on_conflict(
            OnConflict::columns([Column::ServiceId, Column::Name])
                .update_columns([
                    Column::Priority,
                    Column::Host,
                    Column::PathPrefix,
                    Column::Methods,
                    Column::Headers,
                    Column::CallerGroupId,
                    Column::StripPath,
                    Column::PreserveHost,
                    Column::Listeners,
                    Column::StripPrefix,
                ])
                .to_owned(),
        );
    }
    let route = insert.exec_with_returning(db).await?;
    if let Some(groups) = input.replica_groups {
        replica_groups::replace(db, &route, groups).await?;
    }
    Ok(route)
}

pub(super) async fn all(db: &impl ConnectionTrait, service_id: &str) -> Result<Vec<Value>> {
    let routes = query(service_id)
        .order_by_asc(routes::Column::Name)
        .all(db)
        .await?;
    let groups = groups::Entity::find()
        .filter(groups::Column::ServiceId.eq(service_id))
        .order_by_asc(groups::Column::Name)
        .all(db)
        .await?;
    let mut by_route = HashMap::<_, Vec<_>>::new();
    for group in groups {
        by_route
            .entry(group.route_id.clone())
            .or_default()
            .push(replica_groups::view(group));
    }
    Ok(routes
        .into_iter()
        .map(|route| {
            let groups = by_route.remove(&route.id).unwrap_or_default();
            view(route, groups)
        })
        .collect())
}

fn view(route: routes::Model, replica_groups: Vec<Value>) -> Value {
    json!({"id": route.id, "name": route.name, "priority": route.priority, "host": route.host,
        "path_prefix": route.path_prefix, "methods": route.methods, "headers": route.headers,
        "caller_group_id": route.caller_group_id, "strip_path": route.strip_path,
        "preserve_host": route.preserve_host, "listeners": route.listeners,
        "strip_prefix": route.strip_prefix, "replica_groups": replica_groups})
}

async fn list(
    state: web::Data<AdminState>,
    path: web::Path<String>,
    req: HttpRequest,
    page: web::Query<Page>,
) -> Result<HttpResponse> {
    let service = services::find(&state.db, &path).await?;
    let models = page
        .apply(query(&service.id), routes::Column::Name)?
        .all(&state.db)
        .await?;
    Ok(page.response(&req, models, |row| &row.name, fields))
}

fn fields(route: routes::Model) -> Value {
    json!({"id":route.id,"name":route.name,"host":route.host,"path_prefix":route.path_prefix,
        "priority":route.priority,"methods":route.methods,"headers":route.headers,"caller_group_id":route.caller_group_id,
        "strip_path":route.strip_path,"preserve_host":route.preserve_host,"listeners":route.listeners,
        "strip_prefix":route.strip_prefix})
}

async fn get(
    state: web::Data<AdminState>,
    path: web::Path<(String, String)>,
) -> Result<HttpResponse> {
    let (service, route) = path.into_inner();
    let tx = state.snapshot().await?;
    let service = services::find(&tx, &service).await?;
    let route = find(&tx, &service.id, &route).await?;
    let groups = replica_groups::for_route(&tx, &route).await?;
    tx.commit().await?;
    Ok(HttpResponse::Ok().json(view(route, groups)))
}

async fn put(
    state: web::Data<AdminState>,
    path: web::Path<(String, String)>,
    attribution: ReplicaAttribution,
    body: web::Json<RouteInput>,
) -> Result<HttpResponse> {
    let (service, route) = path.into_inner();
    let input = body.into_inner();
    Ok(HttpResponse::Ok()
        .json(write(&state, &service, route, input, Write::Replace, &attribution).await?))
}

async fn create(
    state: web::Data<AdminState>,
    path: web::Path<String>,
    attribution: ReplicaAttribution,
    body: web::Json<NamedRoute>,
) -> Result<HttpResponse> {
    let body = body.into_inner();
    Ok(HttpResponse::Created().json(
        write(
            &state,
            &path,
            body.name,
            body.input,
            Write::Create,
            &attribution,
        )
        .await?,
    ))
}

async fn write(
    state: &AdminState,
    service: &str,
    route: String,
    body: RouteInput,
    write: Write,
    attribution: &ReplicaAttribution,
) -> Result<Value> {
    name(&route)?;
    body.validate()?;
    let tx = state.db.begin().await?;
    let service = services::lock(&tx, service).await?;
    let model = save(&tx, &service.id, route.clone(), body, write).await?;
    let groups = replica_groups::for_route(&tx, &model).await?;
    commit(tx, "route", &route, attribution).await?;
    Ok(view(model, groups))
}

async fn update(
    state: web::Data<AdminState>,
    path: web::Path<(String, String)>,
    attribution: ReplicaAttribution,
    body: web::Json<serde_json::Map<String, Value>>,
) -> Result<HttpResponse> {
    let (service, route) = path.into_inner();
    let tx = state.db.begin().await?;
    let service = services::lock(&tx, &service).await?;
    let existing = find(&tx, &service.id, &route).await?;
    let input: RouteInput = patch(
        json!({"host":existing.host,"path_prefix":existing.path_prefix,"priority":existing.priority,
        "methods":existing.methods,"headers":existing.headers,"caller_group_id":existing.caller_group_id,
        "strip_path":existing.strip_path,"preserve_host":existing.preserve_host,"listeners":existing.listeners,
        "strip_prefix":existing.strip_prefix}),
        body.into_inner(),
    )?;
    input.validate()?;
    let model = save(&tx, &service.id, existing.name, input, Write::Patch).await?;
    let groups = replica_groups::for_route(&tx, &model).await?;
    commit(tx, "route", &route, &attribution).await?;
    Ok(HttpResponse::Ok().json(view(model, groups)))
}

async fn delete(
    state: web::Data<AdminState>,
    path: web::Path<(String, String)>,
    attribution: ReplicaAttribution,
) -> Result<HttpResponse> {
    let (service, route) = path.into_inner();
    let tx = state.db.begin().await?;
    let service = services::lock(&tx, &service).await?;
    let result = routes::Entity::delete_many()
        .filter(routes::Column::ServiceId.eq(service.id))
        .filter(select_name_or_id(
            &route,
            routes::Column::Name,
            routes::Column::Id,
        ))
        .exec(&tx)
        .await?;
    if result.rows_affected != 0 {
        commit(tx, "route", &route, &attribution).await?;
    } else {
        tx.rollback().await?;
    }
    Ok(HttpResponse::NoContent().finish())
}
