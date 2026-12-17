use super::{AdminState, Error, Page, Result, name, routes, select_name_or_id, services, unique};
use actix_web::{HttpRequest, HttpResponse, web};
use sea_orm::{
    ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QueryOrder, Set, sea_query::OnConflict,
};
use serde::Deserialize;
use serde_json::{Value, json};
use vanguard_postgres::{
    models::{replica_groups as groups, routes as route_model},
    new_id,
    service_rules::ReplicaGroupRule,
};

// Replica groups are part of a service version's rules; only their reads remain here.
pub(super) fn configure(config: &mut web::ServiceConfig) {
    config
        .service(
            web::resource("/services/{service}/routes/{route}/replica-groups")
                .route(web::get().to(list)),
        )
        .service(
            web::resource("/services/{service}/routes/{route}/replica-groups/{group}")
                .route(web::get().to(get)),
        );
}

/// A replica group in a route of a startup registration's rules.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct NamedGroup {
    name: String,
    #[serde(default)]
    priority: i32,
}

impl NamedGroup {
    pub(super) fn into_rule(self) -> ReplicaGroupRule {
        ReplicaGroupRule {
            name: self.name,
            priority: self.priority,
        }
    }
}

pub(super) fn validate_list(input: &[NamedGroup]) -> Result<()> {
    unique(
        input.iter().map(|group| &group.name),
        "duplicate replica group name",
    )?;
    for group in input {
        name(&group.name)?;
    }
    Ok(())
}

fn query(route: &route_model::Model) -> sea_orm::Select<groups::Entity> {
    groups::Entity::find().filter(groups::Column::RouteId.eq(route.id.as_str()))
}

pub(super) async fn for_route(
    db: &impl ConnectionTrait,
    route: &route_model::Model,
) -> Result<Vec<Value>> {
    Ok(query(route)
        .order_by_asc(groups::Column::Name)
        .all(db)
        .await?
        .into_iter()
        .map(view)
        .collect())
}

/// Makes the route's replica groups exactly `desired`, upserting by name so kept groups
/// keep their IDs.
pub(super) async fn replace(
    db: &impl ConnectionTrait,
    route: &route_model::Model,
    desired: &[ReplicaGroupRule],
) -> Result<()> {
    let names = desired
        .iter()
        .map(|group| group.name.as_str())
        .collect::<Vec<_>>();
    let mut removed =
        groups::Entity::delete_many().filter(groups::Column::RouteId.eq(route.id.as_str()));
    if !names.is_empty() {
        removed = removed.filter(groups::Column::Name.is_not_in(names));
    }
    removed.exec(db).await?;
    for group in desired {
        groups::Entity::insert(groups::ActiveModel {
            id: Set(new_id()),
            service_id: Set(route.service_id.clone()),
            route_id: Set(route.id.clone()),
            name: Set(group.name.clone()),
            priority: Set(group.priority),
        })
        .on_conflict(
            OnConflict::columns([groups::Column::RouteId, groups::Column::Name])
                .update_column(groups::Column::Priority)
                .to_owned(),
        )
        .exec_without_returning(db)
        .await?;
    }
    Ok(())
}

pub(super) fn view(group: groups::Model) -> Value {
    json!({"id": group.id, "name": group.name, "priority": group.priority})
}

async fn route(
    db: &impl ConnectionTrait,
    service: &str,
    route: &str,
) -> Result<route_model::Model> {
    let service = services::find(db, service).await?;
    routes::find(db, &service.id, route).await
}

async fn list(
    state: web::Data<AdminState>,
    path: web::Path<(String, String)>,
    req: HttpRequest,
    page: web::Query<Page>,
) -> Result<HttpResponse> {
    let (service, route_name) = path.into_inner();
    let route = route(&state.db, &service, &route_name).await?;
    let groups = page
        .apply(query(&route), groups::Column::Name)?
        .all(&state.db)
        .await?;
    Ok(page.response(&req, groups, |row| &row.name, view))
}

async fn get(
    state: web::Data<AdminState>,
    path: web::Path<(String, String, String)>,
) -> Result<HttpResponse> {
    let (service, route_name, group) = path.into_inner();
    let route = route(&state.db, &service, &route_name).await?;
    let model = find(&state.db, &route, &group).await?;
    Ok(HttpResponse::Ok().json(view(model)))
}

async fn find(
    db: &impl ConnectionTrait,
    route: &route_model::Model,
    group: &str,
) -> Result<groups::Model> {
    query(route)
        .filter(select_name_or_id(
            group,
            groups::Column::Name,
            groups::Column::Id,
        ))
        .one(db)
        .await?
        .ok_or(Error::NotFound("replica group"))
}
