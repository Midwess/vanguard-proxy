use super::{
    AdminState, Error, Page, ReplicaAttribution, Result, commit, name, routes, select_name_or_id,
    services, unique,
};
use actix_web::{HttpRequest, HttpResponse, web};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, QueryFilter,
    QueryOrder, Set, TransactionTrait, sea_query::OnConflict,
};
use serde::Deserialize;
use serde_json::{Value, json};
use vanguard_postgres::{
    models::{replica_groups as groups, routes as route_model},
    new_id,
};

pub(super) fn configure(config: &mut web::ServiceConfig) {
    config
        .service(
            web::resource("/services/{service}/routes/{route}/replica-groups")
                .route(web::get().to(list))
                .route(web::post().to(create)),
        )
        .service(
            web::resource("/services/{service}/routes/{route}/replica-groups/{group}")
                .route(web::get().to(get))
                .route(web::put().to(put))
                .route(web::patch().to(update))
                .route(web::delete().to(delete)),
        );
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct NamedGroup {
    name: String,
    #[serde(default)]
    priority: i32,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GroupInput {
    #[serde(default)]
    priority: i32,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GroupPatch {
    priority: Option<i32>,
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

pub(super) async fn replace(
    db: &impl ConnectionTrait,
    route: &route_model::Model,
    desired: Vec<NamedGroup>,
) -> Result<()> {
    let names = desired
        .iter()
        .map(|group| group.name.clone())
        .collect::<Vec<_>>();
    let mut removed =
        groups::Entity::delete_many().filter(groups::Column::RouteId.eq(route.id.as_str()));
    if !names.is_empty() {
        removed = removed.filter(groups::Column::Name.is_not_in(names));
    }
    removed.exec(db).await?;
    for group in desired {
        save(db, route, group.name, group.priority, false).await?;
    }
    Ok(())
}

async fn save(
    db: &impl ConnectionTrait,
    route: &route_model::Model,
    name: String,
    priority: i32,
    create: bool,
) -> Result<groups::Model> {
    let mut insert = groups::Entity::insert(groups::ActiveModel {
        id: Set(new_id()),
        service_id: Set(route.service_id.clone()),
        route_id: Set(route.id.clone()),
        name: Set(name),
        priority: Set(priority),
    });
    if !create {
        insert = insert.on_conflict(
            OnConflict::columns([groups::Column::RouteId, groups::Column::Name])
                .update_column(groups::Column::Priority)
                .to_owned(),
        );
    }
    Ok(insert.exec_with_returning(db).await?)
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

async fn lock_route(
    tx: &DatabaseTransaction,
    service: &str,
    route: &str,
) -> Result<route_model::Model> {
    let service = services::lock(tx, service).await?;
    routes::find(tx, &service.id, route).await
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

async fn put(
    state: web::Data<AdminState>,
    path: web::Path<(String, String, String)>,
    attribution: ReplicaAttribution,
    body: web::Json<GroupInput>,
) -> Result<HttpResponse> {
    let (service, route_name, group) = path.into_inner();
    Ok(HttpResponse::Ok().json(
        write(
            &state,
            &service,
            &route_name,
            group,
            body.priority,
            false,
            &attribution,
        )
        .await?,
    ))
}

async fn create(
    state: web::Data<AdminState>,
    path: web::Path<(String, String)>,
    attribution: ReplicaAttribution,
    body: web::Json<NamedGroup>,
) -> Result<HttpResponse> {
    let (service, route_name) = path.into_inner();
    let body = body.into_inner();
    Ok(HttpResponse::Created().json(
        write(
            &state,
            &service,
            &route_name,
            body.name,
            body.priority,
            true,
            &attribution,
        )
        .await?,
    ))
}

async fn write(
    state: &AdminState,
    service: &str,
    route_name: &str,
    group: String,
    priority: i32,
    create: bool,
    attribution: &ReplicaAttribution,
) -> Result<Value> {
    name(&group)?;
    let tx = state.db.begin().await?;
    let route = lock_route(&tx, service, route_name).await?;
    let model = save(&tx, &route, group.clone(), priority, create).await?;
    commit(tx, "replica_group", &group, attribution).await?;
    Ok(view(model))
}

async fn update(
    state: web::Data<AdminState>,
    path: web::Path<(String, String, String)>,
    attribution: ReplicaAttribution,
    body: web::Json<GroupPatch>,
) -> Result<HttpResponse> {
    let (service, route_name, group) = path.into_inner();
    let tx = state.db.begin().await?;
    let route = lock_route(&tx, &service, &route_name).await?;
    let model = find(&tx, &route, &group).await?;
    if let Some(priority) = body.priority {
        let mut model: groups::ActiveModel = model.into();
        model.priority = Set(priority);
        let model = model.update(&tx).await?;
        commit(tx, "replica_group", &group, &attribution).await?;
        return Ok(HttpResponse::Ok().json(view(model)));
    }
    tx.rollback().await?;
    Ok(HttpResponse::Ok().json(view(model)))
}

async fn delete(
    state: web::Data<AdminState>,
    path: web::Path<(String, String, String)>,
    attribution: ReplicaAttribution,
) -> Result<HttpResponse> {
    let (service, route_name, group) = path.into_inner();
    let tx = state.db.begin().await?;
    let route = lock_route(&tx, &service, &route_name).await?;
    let result = groups::Entity::delete_many()
        .filter(groups::Column::RouteId.eq(route.id))
        .filter(select_name_or_id(
            &group,
            groups::Column::Name,
            groups::Column::Id,
        ))
        .exec(&tx)
        .await?;
    if result.rows_affected != 0 {
        commit(tx, "replica_group", &group, &attribution).await?;
    } else {
        tx.rollback().await?;
    }
    Ok(HttpResponse::NoContent().finish())
}
