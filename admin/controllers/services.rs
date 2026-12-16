use super::{
    AdminState, Error, Named, Page, ReplicaAttribution, Result, commit, name, patch, routes,
    select_name_or_id,
};
use actix_web::{HttpRequest, HttpResponse, web};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, QueryFilter,
    QueryOrder, QuerySelect, Set, TransactionTrait,
    sea_query::{OnConflict, Query},
};
use serde::Deserialize;
use serde_json::{Value, json};
use vanguard_postgres::{
    models::{replicas, services},
    new_id,
};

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
    // Inlined rather than `#[serde(flatten)]`, which disables `deny_unknown_fields`.
    #[serde(default = "default_retries")]
    retries: u16,
    #[serde(default = "default_timeout")]
    connect_timeout_ms: u32,
    #[serde(default = "default_timeout")]
    write_timeout_ms: u32,
    #[serde(default = "default_timeout")]
    read_timeout_ms: u32,
}

impl ServiceInput {
    fn limits(&self) -> UpstreamLimits {
        UpstreamLimits {
            retries: self.retries,
            connect_timeout_ms: self.connect_timeout_ms,
            write_timeout_ms: self.write_timeout_ms,
            read_timeout_ms: self.read_timeout_ms,
        }
    }
}

/// Upstream attempt limits. Omitted fields take Kong's service defaults.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpstreamLimits {
    /// Connection attempts after the first, made only before any request byte is sent.
    #[serde(default = "default_retries")]
    retries: u16,
    #[serde(default = "default_timeout")]
    connect_timeout_ms: u32,
    #[serde(default = "default_timeout")]
    write_timeout_ms: u32,
    #[serde(default = "default_timeout")]
    read_timeout_ms: u32,
}

fn default_retries() -> u16 {
    5
}

fn default_timeout() -> u32 {
    60_000
}

impl UpstreamLimits {
    fn of(service: &services::Model) -> Value {
        json!({"retries": service.retries, "connect_timeout_ms": service.connect_timeout_ms,
            "write_timeout_ms": service.write_timeout_ms, "read_timeout_ms": service.read_timeout_ms})
    }

    fn validate(&self) -> Result<()> {
        if i16::try_from(self.retries).is_err() {
            return Err(Error::BadRequest("retries must be between 0 and 32767"));
        }
        for timeout in [
            self.connect_timeout_ms,
            self.write_timeout_ms,
            self.read_timeout_ms,
        ] {
            if timeout == 0 || i32::try_from(timeout).is_err() {
                return Err(Error::BadRequest(
                    "timeouts must be between 1 and 2147483647 milliseconds",
                ));
            }
        }
        Ok(())
    }

    fn apply(&self, service: &mut services::ActiveModel) {
        // Validated ranges fit the column types.
        service.retries = Set(self.retries as i16);
        service.connect_timeout_ms = Set(self.connect_timeout_ms as i32);
        service.write_timeout_ms = Set(self.write_timeout_ms as i32);
        service.read_timeout_ms = Set(self.read_timeout_ms as i32);
    }
}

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

/// Locks every service with a registration of `replica` in one statement, in ascending
/// service ID order. PostgreSQL locks the rows in that order, so concurrent instance
/// removals that share services cannot deadlock; other writers lock one service each.
pub(super) async fn lock_hosting(
    tx: &DatabaseTransaction,
    replica: &str,
) -> Result<Vec<services::Model>> {
    Ok(hosting(replica).all(tx).await?)
}

fn hosting(replica: &str) -> sea_orm::Select<services::Entity> {
    let registered = Query::select()
        .column(replicas::Column::ServiceId)
        .from(replicas::Entity)
        .and_where(replicas::Column::Id.eq(replica))
        .to_owned();
    services::Entity::find()
        .filter(services::Column::Id.in_subquery(registered))
        .order_by_asc(services::Column::Id)
        .lock_exclusive()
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
        |row| {
            let mut view = UpstreamLimits::of(&row);
            view["id"] = json!(row.id);
            view["name"] = json!(row.name);
            view
        },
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
    attribution: ReplicaAttribution,
    body: web::Json<ServiceInput>,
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
    body: web::Json<Named<ServiceInput>>,
) -> Result<HttpResponse> {
    let input = body.into_inner();
    Ok(HttpResponse::Created()
        .json(save(&state, input.name, input.body, true, &attribution).await?))
}

async fn save(
    state: &AdminState,
    service: String,
    input: ServiceInput,
    create: bool,
    attribution: &ReplicaAttribution,
) -> Result<Value> {
    name(&service)?;
    let limits = input.limits();
    limits.validate()?;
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
    let mut row = services::ActiveModel {
        id: Set(new_id()),
        name: Set(service.clone()),
        ..Default::default()
    };
    limits.apply(&mut row);
    let mut insert = services::Entity::insert(row);
    if !create {
        // A replacement keeps the existing row and ID and resets every setting.
        insert = insert.on_conflict(
            OnConflict::column(services::Column::Name)
                .update_columns([
                    services::Column::Retries,
                    services::Column::ConnectTimeoutMs,
                    services::Column::WriteTimeoutMs,
                    services::Column::ReadTimeoutMs,
                ])
                .to_owned(),
        );
    }
    let model = insert.exec_with_returning(&tx).await?;
    routes::replace(&tx, &model.id, desired_routes).await?;
    let response = view(&tx, model).await?;
    commit(tx, "service", &service, attribution).await?;
    Ok(response)
}

async fn update(
    state: web::Data<AdminState>,
    path: web::Path<String>,
    attribution: ReplicaAttribution,
    body: web::Json<serde_json::Map<String, Value>>,
) -> Result<HttpResponse> {
    let fields = body.into_inner();
    let tx = state.db.begin().await?;
    let existing = lock(&tx, &path).await?;
    if fields.is_empty() {
        // Nothing changed, so the configuration revision stays where it is.
        let response = view(&tx, existing).await?;
        tx.rollback().await?;
        return Ok(HttpResponse::Ok().json(response));
    }
    let limits: UpstreamLimits = patch(UpstreamLimits::of(&existing), fields)?;
    limits.validate()?;
    let mut model: services::ActiveModel = existing.into();
    limits.apply(&mut model);
    let model = model.update(&tx).await?;
    let response = view(&tx, model).await?;
    commit(tx, "service", &path, &attribution).await?;
    Ok(HttpResponse::Ok().json(response))
}

async fn delete(
    state: web::Data<AdminState>,
    path: web::Path<String>,
    attribution: ReplicaAttribution,
) -> Result<HttpResponse> {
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
        commit(tx, "service", &path, &attribution).await?;
    } else {
        tx.rollback().await?;
    }
    Ok(HttpResponse::NoContent().finish())
}

async fn view(db: &impl ConnectionTrait, service: services::Model) -> Result<Value> {
    let routes = routes::all(db, &service.id).await?;
    let mut view = UpstreamLimits::of(&service);
    view["id"] = json!(service.id);
    view["name"] = json!(service.name);
    view["routes"] = json!(routes);
    Ok(view)
}

#[cfg(test)]
mod tests {
    use sea_orm::{DbBackend, QueryTrait};

    #[test]
    fn hosting_services_are_locked_in_one_ordered_statement() {
        let sql = super::hosting("web-7f9c4:0")
            .build(DbBackend::Postgres)
            .to_string();
        assert!(
            sql.ends_with(
                r#"WHERE "services"."id" IN (SELECT "service_id" FROM "replicas" WHERE "replicas"."id" = 'web-7f9c4:0') ORDER BY "services"."id" ASC FOR UPDATE"#
            ),
            "{sql}"
        );
    }
}
