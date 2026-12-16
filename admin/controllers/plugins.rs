//! Built-in plugin collections scoped to a service or one of its routes.
//!
//! Follows Kong's plugin entity shape (`service.id`, `route.id`, `config`, `enabled`).
//! Configuration is validated by `vanguard-plugins` and stored normalized, so reads
//! return every default.

use super::{AdminState, Error, Page, ReplicaAttribution, Result, commit, id, routes, services};
use actix_web::{HttpRequest, HttpResponse, web};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, EntityTrait, IntoActiveModel, QueryFilter, Set,
    TransactionTrait,
};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use vanguard_plugins::{ConfigError, validate};
use vanguard_postgres::{models::plugins, new_id};

pub(super) fn configure(config: &mut web::ServiceConfig) {
    config
        .service(
            web::resource("/services/{service}/plugins")
                .route(web::get().to(list_for_service))
                .route(web::post().to(create_for_service)),
        )
        .service(
            web::resource("/services/{service}/routes/{route}/plugins")
                .route(web::get().to(list_for_route))
                .route(web::post().to(create_for_route)),
        )
        .service(
            web::resource("/plugins/{plugin}")
                .route(web::get().to(get))
                .route(web::patch().to(update))
                .route(web::delete().to(delete)),
        );
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PluginInput {
    name: String,
    #[serde(default)]
    config: Value,
    #[serde(default = "enabled_by_default")]
    enabled: bool,
}

fn enabled_by_default() -> bool {
    true
}

fn view(plugin: plugins::Model) -> Value {
    json!({
        "id": plugin.id,
        "name": plugin.name,
        "service": {"id": plugin.service_id},
        "route": plugin.route_id.map(|id| json!({"id": id})),
        "config": plugin.config,
        "enabled": plugin.enabled,
    })
}

fn config_error(error: ConfigError) -> Error {
    Error::InvalidInput(error.to_string())
}

/// Resolves the route a scoped request names, or `None` for service-level plugins.
async fn route_id(
    db: &impl ConnectionTrait,
    service_id: &str,
    route: Option<&str>,
) -> Result<Option<String>> {
    match route {
        Some(route) => Ok(Some(routes::find(db, service_id, route).await?.id)),
        None => Ok(None),
    }
}

async fn list(
    state: &AdminState,
    request: &HttpRequest,
    page: &Page,
    service: &str,
    route: Option<&str>,
) -> Result<HttpResponse> {
    let tx = state.snapshot().await?;
    let service = services::find(&tx, service).await?;
    let scope = match route_id(&tx, &service.id, route).await? {
        Some(route_id) => plugins::Column::RouteId.eq(route_id),
        None => plugins::Column::RouteId.is_null(),
    };
    let rows = page
        .apply(
            plugins::Entity::find()
                .filter(plugins::Column::ServiceId.eq(&service.id))
                .filter(scope),
            plugins::Column::Id,
        )?
        .all(&tx)
        .await?;
    tx.commit().await?;
    Ok(page.response(request, rows, |row| &row.id, view))
}

async fn list_for_service(
    state: web::Data<AdminState>,
    path: web::Path<String>,
    request: HttpRequest,
    page: web::Query<Page>,
) -> Result<HttpResponse> {
    list(&state, &request, &page, &path, None).await
}

async fn list_for_route(
    state: web::Data<AdminState>,
    path: web::Path<(String, String)>,
    request: HttpRequest,
    page: web::Query<Page>,
) -> Result<HttpResponse> {
    let (service, route) = path.into_inner();
    list(&state, &request, &page, &service, Some(&route)).await
}

async fn create(
    state: &AdminState,
    service: &str,
    route: Option<&str>,
    input: PluginInput,
    attribution: &ReplicaAttribution,
) -> Result<HttpResponse> {
    // Validate before opening a transaction so a rejected body never touches the revision.
    let config = validate(&input.name, &input.config).map_err(config_error)?;
    let tx = state.db.begin().await?;
    let service = services::lock(&tx, service).await?;
    let route_id = route_id(&tx, &service.id, route).await?;
    let plugin = plugins::Entity::insert(plugins::ActiveModel {
        id: Set(new_id()),
        service_id: Set(service.id),
        route_id: Set(route_id),
        name: Set(config.name().as_str().to_owned()),
        config: Set(config.to_json()),
        enabled: Set(input.enabled),
    })
    .exec_with_returning(&tx)
    .await?;
    commit(tx, "plugin", &plugin.id, attribution).await?;
    Ok(HttpResponse::Created().json(view(plugin)))
}

async fn create_for_service(
    state: web::Data<AdminState>,
    path: web::Path<String>,
    attribution: ReplicaAttribution,
    body: web::Json<PluginInput>,
) -> Result<HttpResponse> {
    create(&state, &path, None, body.into_inner(), &attribution).await
}

async fn create_for_route(
    state: web::Data<AdminState>,
    path: web::Path<(String, String)>,
    attribution: ReplicaAttribution,
    body: web::Json<PluginInput>,
) -> Result<HttpResponse> {
    let (service, route) = path.into_inner();
    let input = body.into_inner();
    create(&state, &service, Some(&route), input, &attribution).await
}

async fn find(db: &impl ConnectionTrait, plugin: &str) -> Result<Option<plugins::Model>> {
    Ok(plugins::Entity::find_by_id(plugin.to_owned())
        .one(db)
        .await?)
}

async fn get(state: web::Data<AdminState>, path: web::Path<String>) -> Result<HttpResponse> {
    id(&path)?;
    let plugin = find(&state.db, &path)
        .await?
        .ok_or(Error::NotFound("plugin"))?;
    Ok(HttpResponse::Ok().json(view(plugin)))
}

/// Applies a Kong-style partial update: `config` keys merge into the stored configuration,
/// `enabled` replaces the flag, and every other field is rejected.
fn merge(
    plugin: &plugins::Model,
    mut fields: Map<String, Value>,
) -> Result<(vanguard_plugins::PluginConfig, bool)> {
    let mut config = plugin.config.clone();
    if let Some(changes) = fields.remove("config") {
        let Value::Object(changes) = changes else {
            return Err(Error::BadRequest("config must be an object"));
        };
        let stored = config.as_object_mut().ok_or(Error::Storage)?;
        stored.extend(changes);
    }
    let enabled = match fields.remove("enabled") {
        Some(Value::Bool(enabled)) => enabled,
        Some(_) => return Err(Error::BadRequest("enabled must be a boolean")),
        None => plugin.enabled,
    };
    if !fields.is_empty() {
        return Err(Error::BadRequest("unknown or immutable field"));
    }
    let config = validate(&plugin.name, &config).map_err(config_error)?;
    Ok((config, enabled))
}

async fn update(
    state: web::Data<AdminState>,
    path: web::Path<String>,
    attribution: ReplicaAttribution,
    body: web::Json<Map<String, Value>>,
) -> Result<HttpResponse> {
    id(&path)?;
    let tx = state.db.begin().await?;
    let owner = find(&tx, &path)
        .await?
        .ok_or(Error::NotFound("plugin"))?
        .service_id;
    // Serialize with other writes to the owning service, then read the plugin again.
    services::lock(&tx, &owner).await?;
    let plugin = find(&tx, &path).await?.ok_or(Error::NotFound("plugin"))?;
    let (config, enabled) = merge(&plugin, body.into_inner())?;
    let mut model = plugin.into_active_model();
    model.config = Set(config.to_json());
    model.enabled = Set(enabled);
    let plugin = model.update(&tx).await?;
    commit(tx, "plugin", &plugin.id, &attribution).await?;
    Ok(HttpResponse::Ok().json(view(plugin)))
}

async fn delete(
    state: web::Data<AdminState>,
    path: web::Path<String>,
    attribution: ReplicaAttribution,
) -> Result<HttpResponse> {
    id(&path)?;
    let tx = state.db.begin().await?;
    let Some(plugin) = find(&tx, &path).await? else {
        tx.rollback().await?;
        return Ok(HttpResponse::NoContent().finish());
    };
    services::lock(&tx, &plugin.service_id).await?;
    let deleted = plugins::Entity::delete_by_id(plugin.id)
        .exec(&tx)
        .await?
        .rows_affected;
    if deleted == 0 {
        tx.rollback().await?;
    } else {
        commit(tx, "plugin", &path, &attribution).await?;
    }
    Ok(HttpResponse::NoContent().finish())
}
