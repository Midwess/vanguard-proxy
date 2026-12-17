#![allow(elided_lifetimes_in_paths)]

//! Creates `signing_keys` and generates the gateway's first ed25519 key pair, generation 1.
//! Every proxy signs each upstream forward and middleware callback with the active key;
//! admin serves only the public half. The private key is a PKCS#8 v2 document.

use ring::{
    rand::SystemRandom,
    signature::{Ed25519KeyPair, KeyPair},
};
use sea_orm_migration::{prelude::*, sea_query::extension::postgres::PgBinOper};

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .create_table(
                Table::create()
                    .table("signing_keys")
                    .col(
                        ColumnDef::new("id")
                            .string_len(26)
                            .not_null()
                            .primary_key()
                            .check(Expr::col("id").binary(
                                PgBinOper::Regex,
                                "^[01234567][0123456789ABCDEFGHJKMNPQRSTVWXYZ]{25}$",
                            )),
                    )
                    .col(
                        ColumnDef::new("generation")
                            .integer()
                            .not_null()
                            .unique_key()
                            .check(Expr::col("generation").gte(1)),
                    )
                    .col(
                        ColumnDef::new("algorithm")
                            .text()
                            .not_null()
                            .check(Expr::col("algorithm").is_in(["ed25519"])),
                    )
                    .col(ColumnDef::new("public_key").binary().not_null())
                    .col(ColumnDef::new("private_key").binary().not_null())
                    .col(
                        ColumnDef::new("created_at")
                            .timestamp_with_time_zone()
                            .not_null()
                            .default(Expr::current_timestamp()),
                    )
                    .col(
                        ColumnDef::new("retired_at")
                            .timestamp_with_time_zone()
                            .null(),
                    )
                    .to_owned(),
            )
            .await?;

        // OS randomness; parsing the document back proves it is usable and yields the
        // public key stored next to it.
        let pkcs8 = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
            .map_err(|_| DbErr::Migration("could not generate the gateway signing key".into()))?;
        let key_pair = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).map_err(|_| {
            DbErr::Migration("the generated gateway signing key does not parse".into())
        })?;
        let public_key = key_pair.public_key().as_ref().to_vec();
        manager
            .exec_stmt(
                Query::insert()
                    .into_table("signing_keys")
                    .columns(["id", "generation", "algorithm", "public_key", "private_key"])
                    .values_panic([
                        crate::new_id().into(),
                        1.into(),
                        "ed25519".into(),
                        public_key.into(),
                        pkcs8.as_ref().to_vec().into(),
                    ])
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, _: &SchemaManager) -> Result<(), DbErr> {
        Err(DbErr::Migration(
            "the gateway signing key cannot be recreated; a new key under generation 1 would break every verifier that cached the old one"
                .into(),
        ))
    }
}
