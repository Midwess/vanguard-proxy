//! Named middleware ownership: a name belongs to the service whose current version
//! provides it.

use crate::models::{service_versions, services};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DbErr, EntityTrait, JoinType, QueryFilter, QuerySelect,
    RelationTrait,
};
use serde::Deserialize;

/// The part of a stored rules document that ownership reads.
#[derive(Deserialize)]
struct ProvidedNames {
    #[serde(default)]
    provided_middleware: Vec<ProvidedName>,
}

#[derive(Deserialize)]
struct ProvidedName {
    name: String,
}

/// The names among `names` that another service's current version provides, each with
/// that service's name, sorted by middleware name. Services other than
/// `except_service_id` are read as committed when the query runs, so callers that claim
/// names hold [`crate::revision::lock`] first.
pub async fn middleware_owners(
    db: &impl ConnectionTrait,
    names: &[&str],
    except_service_id: &str,
) -> Result<Vec<(String, String)>, DbErr> {
    if names.is_empty() {
        return Ok(Vec::new());
    }
    let current = service_versions::Entity::find()
        .select_only()
        .column(services::Column::Name)
        .column(service_versions::Column::Rules)
        .join(
            JoinType::InnerJoin,
            services::Relation::ServiceVersions.def().rev(),
        )
        .filter(services::Column::Id.ne(except_service_id))
        .into_tuple::<(String, serde_json::Value)>()
        .all(db)
        .await?;
    let mut owners = Vec::new();
    for (service, rules) in current {
        let provided: ProvidedNames = serde_json::from_value(rules)
            .map_err(|error| DbErr::Json(format!("stored service rules: {error}")))?;
        owners.extend(
            provided
                .provided_middleware
                .into_iter()
                .filter(|provided| names.contains(&provided.name.as_str()))
                .map(|provided| (provided.name, service.clone())),
        );
    }
    owners.sort();
    Ok(owners)
}
