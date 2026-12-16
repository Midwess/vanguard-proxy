use super::{
    AdminState, Error, Named, Page, ReplicaAttribution, Result, commit, name, select_name_or_id,
    unique,
};
use actix_web::{HttpRequest, HttpResponse, web};
use sea_orm::{
    ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect, Set,
    TransactionTrait, entity::prelude::IpNetwork, sea_query::OnConflict,
};
use serde::Deserialize;
use serde_json::{Value, json};
use vanguard_postgres::{
    models::{caller_group_networks as networks, caller_groups as groups},
    new_id,
};

pub(super) fn configure(config: &mut web::ServiceConfig) {
    config
        .service(
            web::resource("/caller-groups")
                .route(web::get().to(list))
                .route(web::post().to(create)),
        )
        .service(
            web::resource("/caller-groups/{group}")
                .route(web::get().to(get))
                .route(web::put().to(put))
                .route(web::patch().to(update))
                .route(web::delete().to(delete)),
        );
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GroupInput {
    networks: Vec<IpNetwork>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GroupPatch {
    networks: Option<Vec<IpNetwork>>,
}

async fn list(
    state: web::Data<AdminState>,
    req: HttpRequest,
    page: web::Query<Page>,
) -> Result<HttpResponse> {
    let groups = page
        .apply(groups::Entity::find(), groups::Column::Name)?
        .all(&state.db)
        .await?;
    Ok(page.response(
        &req,
        groups,
        |row| &row.name,
        |row| json!({"id":row.id,"name":row.name}),
    ))
}

async fn get(state: web::Data<AdminState>, path: web::Path<String>) -> Result<HttpResponse> {
    let tx = state.snapshot().await?;
    let group = query(&path)
        .one(&tx)
        .await?
        .ok_or(Error::NotFound("caller group"))?;
    let response = view(&tx, group).await?;
    tx.commit().await?;
    Ok(HttpResponse::Ok().json(response))
}

fn query(key: &str) -> sea_orm::Select<groups::Entity> {
    groups::Entity::find().filter(select_name_or_id(
        key,
        groups::Column::Name,
        groups::Column::Id,
    ))
}

async fn view(db: &impl ConnectionTrait, group: groups::Model) -> Result<Value> {
    let networks = networks::Entity::find()
        .filter(networks::Column::CallerGroupId.eq(&group.id))
        .order_by_asc(networks::Column::Network)
        .all(db)
        .await?;
    Ok(json!({"id": group.id, "name": group.name,
        "networks": networks.into_iter().map(|row| row.network.to_string()).collect::<Vec<_>>() }))
}

async fn put(
    state: web::Data<AdminState>,
    path: web::Path<String>,
    attribution: ReplicaAttribution,
    body: web::Json<GroupInput>,
) -> Result<HttpResponse> {
    Ok(HttpResponse::Ok().json(
        save(
            &state,
            path.into_inner(),
            body.into_inner(),
            false,
            &attribution,
        )
        .await?,
    ))
}

async fn create(
    state: web::Data<AdminState>,
    attribution: ReplicaAttribution,
    body: web::Json<Named<GroupInput>>,
) -> Result<HttpResponse> {
    let body = body.into_inner();
    Ok(HttpResponse::Created().json(save(&state, body.name, body.body, true, &attribution).await?))
}

async fn save(
    state: &AdminState,
    group_name: String,
    input: GroupInput,
    create: bool,
    attribution: &ReplicaAttribution,
) -> Result<Value> {
    name(&group_name)?;
    let tx = state.db.begin().await?;
    let mut insert = groups::Entity::insert(groups::ActiveModel {
        id: Set(new_id()),
        name: Set(group_name.clone()),
    });
    if !create {
        insert = insert.on_conflict(
            OnConflict::column(groups::Column::Name)
                .update_column(groups::Column::Name)
                .to_owned(),
        );
    }
    let group = insert.exec_with_returning(&tx).await?;
    replace_networks(&tx, &group.id, input.networks).await?;
    let response = view(&tx, group).await?;
    commit(tx, "caller_group", &group_name, attribution).await?;
    Ok(response)
}

async fn update(
    state: web::Data<AdminState>,
    path: web::Path<String>,
    attribution: ReplicaAttribution,
    body: web::Json<GroupPatch>,
) -> Result<HttpResponse> {
    let tx = state.db.begin().await?;
    let group = query(&path)
        .lock_exclusive()
        .one(&tx)
        .await?
        .ok_or(Error::NotFound("caller group"))?;
    if let Some(networks) = body.into_inner().networks {
        replace_networks(&tx, &group.id, networks).await?;
    }
    let response = view(&tx, group).await?;
    commit(tx, "caller_group", &path, &attribution).await?;
    Ok(HttpResponse::Ok().json(response))
}

async fn replace_networks(
    db: &impl ConnectionTrait,
    group_id: &str,
    desired: Vec<IpNetwork>,
) -> Result<()> {
    unique(desired.iter(), "duplicate caller network")?;
    if desired.iter().any(|net| net.ip() != net.network()) {
        return Err(Error::BadRequest(
            "caller networks must use their network address",
        ));
    }
    networks::Entity::delete_many()
        .filter(networks::Column::CallerGroupId.eq(group_id))
        .exec(db)
        .await?;
    if !desired.is_empty() {
        networks::Entity::insert_many(desired.into_iter().map(|network| networks::ActiveModel {
            network: Set(network),
            caller_group_id: Set(group_id.to_owned()),
        }))
        .exec_without_returning(db)
        .await?;
    }
    Ok(())
}

async fn delete(
    state: web::Data<AdminState>,
    path: web::Path<String>,
    attribution: ReplicaAttribution,
) -> Result<HttpResponse> {
    let tx = state.db.begin().await?;
    let result = groups::Entity::delete_many()
        .filter(select_name_or_id(
            &path,
            groups::Column::Name,
            groups::Column::Id,
        ))
        .exec(&tx)
        .await?;
    if result.rows_affected != 0 {
        commit(tx, "caller_group", &path, &attribution).await?;
    } else {
        tx.rollback().await?;
    }
    Ok(HttpResponse::NoContent().finish())
}
