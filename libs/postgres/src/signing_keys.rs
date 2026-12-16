//! The gateway's signing keys: the proxy signs with the active one, admin publishes the
//! public halves.

use crate::models::signing_keys;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DbErr, EntityTrait, FromQueryResult, QueryFilter, QueryOrder,
    QuerySelect, prelude::DateTimeWithTimeZone,
};

/// A gateway public key as admin serves it. Never carries the private key.
#[derive(Clone, Debug, FromQueryResult)]
pub struct PublicSigningKey {
    pub generation: i32,
    pub algorithm: String,
    /// 32 bytes for ed25519.
    pub public_key: Vec<u8>,
    pub created_at: DateTimeWithTimeZone,
}

/// The key the proxy signs with: the highest generation that is not retired. The row
/// holds the private key; never log it.
pub async fn active(db: &impl ConnectionTrait) -> Result<Option<signing_keys::Model>, DbErr> {
    signing_keys::Entity::find()
        .filter(signing_keys::Column::RetiredAt.is_null())
        .order_by_desc(signing_keys::Column::Generation)
        .one(db)
        .await
}

/// Every key that is not retired, by generation, selecting only public columns.
pub async fn public_keys(db: &impl ConnectionTrait) -> Result<Vec<PublicSigningKey>, DbErr> {
    published().into_model::<PublicSigningKey>().all(db).await
}

/// The published keys' query: the private column is never selected.
fn published() -> sea_orm::Select<signing_keys::Entity> {
    signing_keys::Entity::find()
        .select_only()
        .column(signing_keys::Column::Generation)
        .column(signing_keys::Column::Algorithm)
        .column(signing_keys::Column::PublicKey)
        .column(signing_keys::Column::CreatedAt)
        .filter(signing_keys::Column::RetiredAt.is_null())
        .order_by_asc(signing_keys::Column::Generation)
}

#[cfg(test)]
mod tests {
    use sea_orm::{DbBackend, QueryTrait};

    #[test]
    fn published_keys_never_select_the_private_column() {
        let sql = super::published().build(DbBackend::Postgres).to_string();
        assert_eq!(
            sql,
            r#"SELECT "signing_keys"."generation", "signing_keys"."algorithm", "signing_keys"."public_key", "signing_keys"."created_at" FROM "signing_keys" WHERE "signing_keys"."retired_at" IS NULL ORDER BY "signing_keys"."generation" ASC"#
        );
    }
}
