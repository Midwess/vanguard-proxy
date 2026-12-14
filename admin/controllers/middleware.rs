use super::{AdminState, Error, Result, commit, endpoint, services};
use actix_web::{HttpResponse, web};
use sea_orm::{ActiveModelTrait, EntityTrait, Set, TransactionTrait, sea_query::OnConflict};
use serde::Deserialize;
use serde_json::json;
use vanguard_postgres::models::middleware_bindings;

pub(super) fn configure(config: &mut web::ServiceConfig) {
    config.service(
        web::resource("/services/{service}/middleware")
            .route(web::get().to(get))
            .route(web::put().to(put))
            .route(web::patch().to(update))
            .route(web::delete().to(delete)),
    );
}

async fn update(
    state: web::Data<AdminState>,
    path: web::Path<String>,
    body: web::Json<BindingInput>,
) -> Result<HttpResponse> {
    let url = endpoint(&body.callback_url, &["http", "https"])?;
    let tx = state.db.begin().await?;
    let service = services::lock(&tx, &path).await?;
    let model = middleware_bindings::Entity::find_by_id(service.id)
        .one(&tx)
        .await?
        .ok_or(Error::NotFound("middleware binding"))?;
    let mut model: middleware_bindings::ActiveModel = model.into();
    model.callback_url = Set(url);
    let binding = model.update(&tx).await?;
    commit(tx, "middleware", &path).await?;
    Ok(HttpResponse::Ok().json(json!({"callback_url": binding.callback_url})))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BindingInput {
    callback_url: String,
}

async fn get(state: web::Data<AdminState>, path: web::Path<String>) -> Result<HttpResponse> {
    let service = services::find(&state.db, &path).await?;
    let binding = middleware_bindings::Entity::find_by_id(service.id)
        .one(&state.db)
        .await?
        .ok_or(Error::NotFound("middleware binding"))?;
    Ok(HttpResponse::Ok().json(json!({"callback_url": binding.callback_url})))
}

async fn put(
    state: web::Data<AdminState>,
    path: web::Path<String>,
    body: web::Json<BindingInput>,
) -> Result<HttpResponse> {
    let url = endpoint(&body.callback_url, &["http", "https"])?;
    let tx = state.db.begin().await?;
    let service = services::lock(&tx, &path).await?;
    let binding = middleware_bindings::Entity::insert(middleware_bindings::ActiveModel {
        service_id: Set(service.id),
        callback_url: Set(url),
    })
    .on_conflict(
        OnConflict::column(middleware_bindings::Column::ServiceId)
            .update_column(middleware_bindings::Column::CallbackUrl)
            .to_owned(),
    )
    .exec_with_returning(&tx)
    .await?;
    commit(tx, "middleware", &path).await?;
    Ok(HttpResponse::Ok().json(json!({"callback_url": binding.callback_url})))
}

async fn delete(state: web::Data<AdminState>, path: web::Path<String>) -> Result<HttpResponse> {
    let tx = state.db.begin().await?;
    let service = services::lock(&tx, &path).await?;
    let result = middleware_bindings::Entity::delete_by_id(service.id)
        .exec(&tx)
        .await?;
    if result.rows_affected != 0 {
        commit(tx, "middleware", &path).await?;
    } else {
        tx.rollback().await?;
    }
    Ok(HttpResponse::NoContent().finish())
}
