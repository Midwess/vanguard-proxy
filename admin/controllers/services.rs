use super::{
    AdminState, Error, Named, Page, Result, commit, name, patch, routes, select_name_or_id,
};
use actix_web::{HttpRequest, HttpResponse, web};
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, EntityTrait, QueryFilter, QuerySelect, Set,
    TransactionTrait, sea_query::OnConflict,
};
use serde::Deserialize;
use serde_json::{Value, json};
use vanguard_postgres::{models::services, new_id};

pub(super) fn configure(config: &mut web::ServiceConfig) {
    config
        .service(
            web::resource("/services")
                .route(web::get().to(list))
                .route(web::post().to(create)),
        )
        .service(
            web::resource("/services/{service}")
                .route(web::get().to(get))
                .route(web::put().to(put))
                .route(web::patch().to(update))
                .route(web::delete().to(delete)),
        );
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ServiceInput {
    routes: Option<Vec<routes::NamedRoute>>,
}

/// Service fields that `PATCH` may change. Plugins are managed through plugin collections.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ServiceFields {}

pub(super) async fn find(db: &impl ConnectionTrait, service: &str) -> Result<services::Model> {
    query(service)
        .one(db)
        .await?
        .ok_or(Error::NotFound("service"))
}

// Child writes take the same service row lock as replacement and deletion.
pub(super) async fn lock(tx: &DatabaseTransaction, service: &str) -> Result<services::Model> {
    query(service)
        .lock_exclusive()
        .one(tx)
        .await?
        .ok_or(Error::NotFound("service"))
}

fn query(service: &str) -> sea_orm::Select<services::Entity> {
    services::Entity::find().filter(select_name_or_id(
        service,
        services::Column::Name,
        services::Column::Id,
    ))
}

async fn list(
    state: web::Data<AdminState>,
    req: HttpRequest,
    page: web::Query<Page>,
) -> Result<HttpResponse> {
    let rows = page
        .apply(services::Entity::find(), services::Column::Name)?
        .all(&state.db)
        .await?;
    Ok(page.response(
        &req,
        rows,
        |row| &row.name,
        |row| json!({"id":row.id,"name":row.name}),
    ))
}

async fn get(state: web::Data<AdminState>, path: web::Path<String>) -> Result<HttpResponse> {
    let tx = state.snapshot().await?;
    let service = find(&tx, &path).await?;
    let response = view(&tx, service).await?;
    tx.commit().await?;
    Ok(HttpResponse::Ok().json(response))
}

async fn put(
    state: web::Data<AdminState>,
    path: web::Path<String>,
    body: web::Json<ServiceInput>,
) -> Result<HttpResponse> {
    Ok(HttpResponse::Ok().json(save(&state, path.into_inner(), body.into_inner(), false).await?))
}

async fn create(
    state: web::Data<AdminState>,
    body: web::Json<Named<ServiceInput>>,
) -> Result<HttpResponse> {
    let input = body.into_inner();
    Ok(HttpResponse::Created().json(save(&state, input.name, input.body, true).await?))
}

async fn save(
    state: &AdminState,
    service: String,
    input: ServiceInput,
    create: bool,
) -> Result<Value> {
    name(&service)?;
    let desired_routes = match input.routes {
        Some(routes) => routes,
        None if create => Vec::new(),
        None => {
            return Err(Error::BadRequest(
                "service PUT requires its complete routes array",
            ));
        }
    };
    routes::validate_list(&desired_routes)?;

    let tx = state.db.begin().await?;
    let mut insert = services::Entity::insert(services::ActiveModel {
        id: Set(new_id()),
        name: Set(service.clone()),
    });
    if !create {
        // Rewriting the name to itself keeps the existing row and returns it.
        insert = insert.on_conflict(
            OnConflict::column(services::Column::Name)
                .update_column(services::Column::Name)
                .to_owned(),
        );
    }
    let model = insert.exec_with_returning(&tx).await?;
    routes::replace(&tx, &model.id, desired_routes).await?;
    let response = view(&tx, model).await?;
    commit(tx, "service", &service).await?;
    Ok(response)
}

async fn update(
    state: web::Data<AdminState>,
    path: web::Path<String>,
    body: web::Json<serde_json::Map<String, Value>>,
) -> Result<HttpResponse> {
    let tx = state.db.begin().await?;
    let existing = lock(&tx, &path).await?;
    let ServiceFields {} = patch(json!({}), body.into_inner())?;
    // No field changed, so the configuration revision stays where it is.
    let response = view(&tx, existing).await?;
    tx.rollback().await?;
    Ok(HttpResponse::Ok().json(response))
}

async fn delete(state: web::Data<AdminState>, path: web::Path<String>) -> Result<HttpResponse> {
    let tx = state.db.begin().await?;
    let result = services::Entity::delete_many()
        .filter(select_name_or_id(
            &path,
            services::Column::Name,
            services::Column::Id,
        ))
        .exec(&tx)
        .await?;
    if result.rows_affected != 0 {
        commit(tx, "service", &path).await?;
    } else {
        tx.rollback().await?;
    }
    Ok(HttpResponse::NoContent().finish())
}

async fn view(db: &impl ConnectionTrait, service: services::Model) -> Result<Value> {
    let routes = routes::all(db, &service.id).await?;
    Ok(json!({"id": service.id, "name": service.name, "routes": routes}))
}
