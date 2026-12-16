//! Built-in plugins, scoped to a service or one of its routes.
//!
//! Follows Kong's plugin entity shape (`service.id`, `route.id`, `config`, `enabled`).
//! Plugins are part of a service version's rules: configuration is validated by
//! `vanguard-plugins` at registration and stored normalized, so reads return every
//! default. Only reads are served here.

use super::{AdminState, Error, Page, Result, id, routes, services, unique};
use actix_web::{HttpRequest, HttpResponse, web};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, EntityTrait, IntoActiveModel, QueryFilter, Set,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashMap;
use vanguard_plugins::{ConfigError, validate};
use vanguard_postgres::{
    models::plugins,
    new_id,
    service_rules::{PluginRule, ServiceRules},
};

pub(super) fn configure(config: &mut web::ServiceConfig) {
    config
        .service(
            web::resource("/services/{service}/plugins").route(web::get().to(list_for_service)),
        )
        .service(
            web::resource("/services/{service}/routes/{route}/plugins")
                .route(web::get().to(list_for_route)),
        )
        .service(web::resource("/plugins/{plugin}").route(web::get().to(get)));
}

/// A plugin in a startup registration's rules.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PluginInput {
    name: String,
    #[serde(default)]
    config: Value,
    #[serde(default = "enabled_by_default")]
    enabled: bool,
}

fn enabled_by_default() -> bool {
    true
}

/// Validates one scope's plugins and replaces each configuration with its normalized
/// form. A plugin name may appear once per scope.
pub(super) fn rules(inputs: Vec<PluginInput>) -> Result<Vec<PluginRule>> {
    let rules = inputs
        .into_iter()
        .map(|input| {
            let config = validate(&input.name, &input.config).map_err(config_error)?;
            Ok(PluginRule {
                name: config.name().as_str().to_owned(),
                config: config.to_json(),
                enabled: input.enabled,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    unique(rules.iter().map(|rule| &rule.name), "duplicate plugin name")?;
    Ok(rules)
}

/// Makes the service's plugins exactly those of `rules`. Plugins are matched by scope and
/// name, so a kept plugin keeps its ID, and with it its rate-limit counters. `routes` maps
/// each route name in `rules` to its ID.
pub(super) async fn replace(
    db: &impl ConnectionTrait,
    service_id: &str,
    rules: &ServiceRules,
    routes: &HashMap<String, String>,
) -> Result<()> {
    let mut desired = HashMap::<(Option<String>, String), &PluginRule>::new();
    for plugin in &rules.plugins {
        desired.insert((None, plugin.name.clone()), plugin);
    }
    for route in &rules.routes {
        let route_id = routes.get(&route.name).ok_or(Error::Storage)?;
        for plugin in &route.plugins {
            desired.insert((Some(route_id.clone()), plugin.name.clone()), plugin);
        }
    }

    let mut removed = Vec::new();
    for row in plugins::Entity::find()
        .filter(plugins::Column::ServiceId.eq(service_id))
        .all(db)
        .await?
    {
        match desired.remove(&(row.route_id.clone(), row.name.clone())) {
            Some(plugin) if row.config == plugin.config && row.enabled == plugin.enabled => {}
            Some(plugin) => {
                let mut row = row.into_active_model();
                row.config = Set(plugin.config.clone());
                row.enabled = Set(plugin.enabled);
                row.update(db).await?;
            }
            None => removed.push(row.id),
        }
    }
    if !removed.is_empty() {
        plugins::Entity::delete_many()
            .filter(plugins::Column::Id.is_in(removed))
            .exec(db)
            .await?;
    }
    for ((route_id, name), plugin) in desired {
        plugins::Entity::insert(plugins::ActiveModel {
            id: Set(new_id()),
            service_id: Set(service_id.to_owned()),
            route_id: Set(route_id),
            name: Set(name),
            config: Set(plugin.config.clone()),
            enabled: Set(plugin.enabled),
        })
        .exec_without_returning(db)
        .await?;
    }
    Ok(())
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
