#![allow(elided_lifetimes_in_paths)]

//! Service versions: one immutable rules document per `(service, version)`, the service's
//! current version, and each replica's version, group names, rules hash and status.
//!
//! Existing services keep serving: their rows become the rules of version `0.0.0`, which
//! becomes current, and their replicas get `0.0.0` with status `current`. Each route's
//! `listeners` is copied as stored, including `[]` (every listener), so no route's
//! exposure changes. Existing memberships are kept.

use crate::service_rules::{PluginRule, ReplicaGroupRule, RouteRule, ServiceRules};
use sea_orm_migration::{prelude::*, sea_orm::QueryResult};
use sea_query::extension::postgres::PgBinOper;
use std::collections::{BTreeMap, BTreeSet};

/// SemVer 2.0.0 without build metadata, as admin stores it.
const VERSION_PATTERN: &str =
    r"^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[0-9A-Za-z.-]+)?$";
const LEGACY_VERSION: &str = "0.0.0";
const CURRENT_VERSION_FOREIGN_KEY: &str = "services_current_version_fkey";
const REPLICA_COLUMNS: [&str; 4] = ["version", "groups", "rules_hash", "status"];

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .create_table(
                Table::create()
                    .table("service_versions")
                    .col(ColumnDef::new("service_id").string_len(26).not_null())
                    .col(version_column().not_null())
                    .col(ColumnDef::new("rules").json_binary().not_null())
                    .col(
                        ColumnDef::new("rules_hash")
                            .string_len(64)
                            .not_null()
                            .check(
                                Expr::col("rules_hash").binary(PgBinOper::Regex, "^[0-9a-f]{64}$"),
                            ),
                    )
                    .col(
                        ColumnDef::new("withdrawn")
                            .boolean()
                            .not_null()
                            .default(false),
                    )
                    .check(
                        Func::cust("jsonb_typeof")
                            .arg(Expr::col("rules"))
                            .eq("object"),
                    )
                    .primary_key(Index::create().col("service_id").col("version"))
                    .foreign_key(
                        ForeignKey::create()
                            .from("service_versions", "service_id")
                            .to("services", "id")
                            .on_delete(ForeignKeyAction::Cascade),
                    )
                    .to_owned(),
            )
            .await?;

        // NULL until a version is accepted. MATCH SIMPLE skips the check while NULL, and
        // NO ACTION lets a deleted service's cascade to its versions pass at the end of
        // the statement.
        manager
            .alter_table(
                Table::alter()
                    .table("services")
                    .add_column(ColumnDef::new("current_version").string_len(128).null())
                    .to_owned(),
            )
            .await?;
        manager
            .create_foreign_key(
                ForeignKey::create()
                    .name(CURRENT_VERSION_FOREIGN_KEY)
                    .from("services", ("id", "current_version"))
                    .to("service_versions", ("service_id", "version"))
                    .to_owned(),
            )
            .await?;

        manager
            .alter_table(
                Table::alter()
                    .table("replicas")
                    .add_column(version_column().null())
                    .add_column(
                        ColumnDef::new("groups")
                            .array(ColumnType::Text)
                            .not_null()
                            .default(Vec::<String>::new()),
                    )
                    .add_column(ColumnDef::new("rules_hash").string_len(64).null())
                    .add_column(
                        ColumnDef::new("status")
                            .string_len(16)
                            .not_null()
                            .default("current")
                            .check(Expr::col("status").is_in(["current", "outdated", "conflict"])),
                    )
                    .to_owned(),
            )
            .await?;

        backfill_legacy_versions(manager.get_connection()).await?;

        manager
            .alter_table(
                Table::alter()
                    .table("replicas")
                    .modify_column(ColumnDef::new("version").string_len(128).not_null())
                    .modify_column(ColumnDef::new("rules_hash").string_len(64).not_null())
                    .to_owned(),
            )
            .await
    }

    /// Drops the version history. Routing keeps the materialized rows of each service's
    /// current version, and existing memberships.
    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .drop_foreign_key(
                ForeignKey::drop()
                    .name(CURRENT_VERSION_FOREIGN_KEY)
                    .table("services")
                    .to_owned(),
            )
            .await?;
        manager
            .alter_table(
                Table::alter()
                    .table("services")
                    .drop_column("current_version")
                    .to_owned(),
            )
            .await?;
        let mut replicas = Table::alter().table("replicas").to_owned();
        for column in REPLICA_COLUMNS {
            replicas.drop_column(column);
        }
        manager.alter_table(replicas).await?;
        manager
            .drop_table(Table::drop().table("service_versions").to_owned())
            .await
    }
}

fn version_column() -> ColumnDef {
    ColumnDef::new("version")
        .string_len(128)
        .check(Expr::col("version").binary(PgBinOper::Regex, VERSION_PATTERN))
        .to_owned()
}

/// Stores the rules of every service that has no version yet as version `0.0.0`, makes it
/// current, and gives the service's replicas `0.0.0`, its hash, status `current`, and the
/// names of the groups they are members of.
///
/// Reads rows with SeaQuery selects of named columns, never through the generated
/// entities, so later columns cannot break it.
pub async fn backfill_legacy_versions(db: &impl ConnectionTrait) -> Result<(), DbErr> {
    let services = db
        .query_all(
            &Query::select()
                .columns([
                    "id",
                    "retries",
                    "connect_timeout_ms",
                    "write_timeout_ms",
                    "read_timeout_ms",
                ])
                .from("services")
                .and_where(Expr::col("current_version").is_null())
                .and_where(Expr::not_exists(
                    Query::select()
                        .expr(Expr::val(1))
                        .from("service_versions")
                        .and_where(
                            Expr::col(("service_versions", "service_id"))
                                .equals(("services", "id")),
                        )
                        .to_owned(),
                ))
                .order_by("id", Order::Asc)
                .to_owned(),
        )
        .await?;
    for service in services {
        let service_id: String = service.try_get("", "id")?;
        let rules = legacy_rules(db, &service_id, &service).await?;
        let hash = rules.hash();
        let document = serde_json::to_value(&rules)
            .map_err(|error| DbErr::Migration(format!("service rules: {error}")))?;
        db.execute(
            &Query::insert()
                .into_table("service_versions")
                .columns(["service_id", "version", "rules", "rules_hash"])
                .values_panic([
                    Expr::val(service_id.as_str()),
                    Expr::val(LEGACY_VERSION),
                    Expr::val(document),
                    Expr::val(hash.as_str()),
                ])
                .to_owned(),
        )
        .await?;
        db.execute(
            &Query::update()
                .table("services")
                .value("current_version", LEGACY_VERSION)
                .and_where(Expr::col("id").eq(service_id.as_str()))
                .to_owned(),
        )
        .await?;
        db.execute(
            &Query::update()
                .table("replicas")
                .value("version", LEGACY_VERSION)
                .value("rules_hash", hash.as_str())
                .value("status", "current")
                .and_where(Expr::col("service_id").eq(service_id.as_str()))
                .to_owned(),
        )
        .await?;
        for (replica, groups) in member_groups(db, &service_id).await? {
            db.execute(
                &Query::update()
                    .table("replicas")
                    .value("groups", groups.into_iter().collect::<Vec<_>>())
                    .and_where(Expr::col("service_id").eq(service_id.as_str()))
                    .and_where(Expr::col("id").eq(replica))
                    .to_owned(),
            )
            .await?;
        }
    }
    Ok(())
}

/// The service's routes, replica groups, plugins (disabled ones included) and limits as
/// one normalized document.
async fn legacy_rules(
    db: &impl ConnectionTrait,
    service_id: &str,
    service: &QueryResult,
) -> Result<ServiceRules, DbErr> {
    let limit = |column: &str| -> Result<u32, DbErr> {
        let value: i32 = service.try_get("", column)?;
        <u32 as TryFrom<i32>>::try_from(value).map_err(|_| invalid(column))
    };
    let retries: i16 = service.try_get("", "retries")?;

    let mut groups = BTreeMap::<String, Vec<ReplicaGroupRule>>::new();
    for row in db
        .query_all(
            &Query::select()
                .columns(["route_id", "name", "priority"])
                .from("replica_groups")
                .and_where(Expr::col("service_id").eq(service_id))
                .to_owned(),
        )
        .await?
    {
        groups
            .entry(row.try_get("", "route_id")?)
            .or_default()
            .push(ReplicaGroupRule {
                name: row.try_get("", "name")?,
                priority: row.try_get("", "priority")?,
            });
    }

    let mut service_plugins = Vec::new();
    let mut route_plugins = BTreeMap::<String, Vec<PluginRule>>::new();
    for row in db
        .query_all(
            &Query::select()
                .columns(["route_id", "name", "config", "enabled"])
                .from("plugins")
                .and_where(Expr::col("service_id").eq(service_id))
                .to_owned(),
        )
        .await?
    {
        let plugin = PluginRule {
            name: row.try_get("", "name")?,
            config: row.try_get("", "config")?,
            enabled: row.try_get("", "enabled")?,
        };
        match row.try_get::<Option<String>>("", "route_id")? {
            Some(route) => route_plugins.entry(route).or_default().push(plugin),
            None => service_plugins.push(plugin),
        }
    }

    let mut routes = Vec::new();
    for row in db
        .query_all(
            &Query::select()
                .columns([
                    "id",
                    "name",
                    "priority",
                    "host",
                    "path_prefix",
                    "methods",
                    "headers",
                    "caller_group_id",
                    "strip_path",
                    "preserve_host",
                    "listeners",
                    "strip_prefix",
                ])
                .from("routes")
                .and_where(Expr::col("service_id").eq(service_id))
                .to_owned(),
        )
        .await?
    {
        let id: String = row.try_get("", "id")?;
        let headers: serde_json::Value = row.try_get("", "headers")?;
        routes.push(RouteRule {
            name: row.try_get("", "name")?,
            priority: row.try_get("", "priority")?,
            host: row.try_get("", "host")?,
            path_prefix: row.try_get("", "path_prefix")?,
            methods: row.try_get("", "methods")?,
            headers: serde_json::from_value(headers).map_err(|_| invalid("headers"))?,
            caller_group_id: row.try_get("", "caller_group_id")?,
            strip_path: row.try_get("", "strip_path")?,
            strip_prefix: row.try_get("", "strip_prefix")?,
            preserve_host: row.try_get("", "preserve_host")?,
            // As stored: `[]` keeps accepting every listener.
            listeners: row.try_get("", "listeners")?,
            replica_groups: groups.remove(&id).unwrap_or_default(),
            plugins: route_plugins.remove(&id).unwrap_or_default(),
            middleware: None,
        });
    }

    let mut rules = ServiceRules {
        retries: <u16 as TryFrom<i16>>::try_from(retries).map_err(|_| invalid("retries"))?,
        connect_timeout_ms: limit("connect_timeout_ms")?,
        write_timeout_ms: limit("write_timeout_ms")?,
        read_timeout_ms: limit("read_timeout_ms")?,
        plugins: service_plugins,
        routes,
        middleware: Vec::new(),
        provided_middleware: Vec::new(),
    };
    rules.normalize();
    Ok(rules)
}

/// The distinct names of the groups each of the service's replicas is a member of.
async fn member_groups(
    db: &impl ConnectionTrait,
    service_id: &str,
) -> Result<BTreeMap<String, BTreeSet<String>>, DbErr> {
    let mut members = BTreeMap::<String, BTreeSet<String>>::new();
    for row in db
        .query_all(
            &Query::select()
                .column(("replica_group_memberships", "replica_id"))
                .column(("replica_groups", "name"))
                .from("replica_group_memberships")
                .inner_join(
                    "replica_groups",
                    Expr::col(("replica_groups", "service_id"))
                        .equals(("replica_group_memberships", "service_id"))
                        .and(
                            Expr::col(("replica_groups", "id"))
                                .equals(("replica_group_memberships", "replica_group_id")),
                        ),
                )
                .and_where(Expr::col(("replica_group_memberships", "service_id")).eq(service_id))
                .to_owned(),
        )
        .await?
    {
        members
            .entry(row.try_get("", "replica_id")?)
            .or_default()
            .insert(row.try_get("", "name")?);
    }
    Ok(members)
}

fn invalid(column: &str) -> DbErr {
    DbErr::Migration(format!("legacy {column} cannot be stored as service rules"))
}
