use super::{
    AdminState, Error, Page, ReplicaAttribution, Result, commit, routes, select_name_or_id,
};
use actix_web::{HttpRequest, HttpResponse, web};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, QueryFilter, QueryOrder,
    QuerySelect, Set, TransactionTrait,
    sea_query::{OnConflict, Query},
};
use serde_json::{Value, json};
use vanguard_postgres::{
    models::{replicas, services},
    new_id,
    service_rules::ServiceRules,
};

// Services are created by startup registration and change only through their versions.
pub(super) fn configure(config: &mut web::ServiceConfig) {
    config
        .service(web::resource("/services").route(web::get().to(list)))
        .service(
            web::resource("/services/{service}")
                .route(web::get().to(get))
                .route(web::delete().to(delete)),
        );
}

/// Upstream attempt limits. Omitted fields take Kong's service defaults.
pub(super) struct UpstreamLimits {
    /// Connection attempts after the first, made only before any request byte is sent.
    pub(super) retries: u16,
    pub(super) connect_timeout_ms: u32,
    pub(super) write_timeout_ms: u32,
    pub(super) read_timeout_ms: u32,
}

pub(super) fn default_retries() -> u16 {
    5
}

pub(super) fn default_timeout() -> u32 {
    60_000
}

impl UpstreamLimits {
    fn of(service: &services::Model) -> Value {
        json!({"retries": service.retries, "connect_timeout_ms": service.connect_timeout_ms,
            "write_timeout_ms": service.write_timeout_ms, "read_timeout_ms": service.read_timeout_ms})
    }

    pub(super) fn validate(&self) -> Result<()> {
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

    /// Writes the limits of validated rules to the service row.
    pub(super) fn apply(rules: &ServiceRules, service: &mut services::ActiveModel) -> Result<()> {
        let limits = Self {
            retries: rules.retries,
            connect_timeout_ms: rules.connect_timeout_ms,
            write_timeout_ms: rules.write_timeout_ms,
            read_timeout_ms: rules.read_timeout_ms,
        };
        // Stored rules were validated when they were registered.
        limits.validate().map_err(|_| Error::Storage)?;
        service.retries = Set(limits.retries as i16);
        service.connect_timeout_ms = Set(limits.connect_timeout_ms as i32);
        service.write_timeout_ms = Set(limits.write_timeout_ms as i32);
        service.read_timeout_ms = Set(limits.read_timeout_ms as i32);
        Ok(())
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

/// Creates the service `name` if it is missing, then locks it. Concurrent first
/// registrations both succeed: the later insert does nothing once the earlier one commits.
pub(super) async fn lock_or_create(
    tx: &DatabaseTransaction,
    name: &str,
) -> Result<services::Model> {
    services::Entity::insert(services::ActiveModel {
        id: Set(new_id()),
        name: Set(name.to_owned()),
        ..Default::default()
    })
    .on_conflict(
        OnConflict::column(services::Column::Name)
            .do_nothing()
            .to_owned(),
    )
    .exec_without_returning(tx)
    .await?;
    lock(tx, name).await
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
    Ok(page.response(&req, rows, |row| &row.name, fields))
}

async fn get(state: web::Data<AdminState>, path: web::Path<String>) -> Result<HttpResponse> {
    let tx = state.snapshot().await?;
    let service = find(&tx, &path).await?;
    let response = view(&tx, service).await?;
    tx.commit().await?;
    Ok(HttpResponse::Ok().json(response))
}

/// Removes the service with its routes, replicas, plugins and every stored version, so the
/// next registration of any version becomes current.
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

/// The service row: its ID, name, current version and the current version's limits.
fn fields(service: services::Model) -> Value {
    let mut view = UpstreamLimits::of(&service);
    view["id"] = json!(service.id);
    view["name"] = json!(service.name);
    view["current_version"] = json!(service.current_version);
    view
}

/// The service with its current version's routes.
pub(super) async fn view(db: &impl ConnectionTrait, service: services::Model) -> Result<Value> {
    let routes = routes::all(db, &service.id).await?;
    let mut view = fields(service);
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
