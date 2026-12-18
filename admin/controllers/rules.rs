//! The service rules of a startup registration: their wire format, validation, defaults,
//! and the check against global state that can reject a whole version.

use super::{
    Error, Result, plugins, replica_groups,
    routes::RouteInput,
    services::{UpstreamLimits, default_retries, default_timeout},
    unique, valid_name,
};
use actix_web::http::header::HeaderName;
use sea_orm::{
    ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, QuerySelect, sea_query::LockType,
};
use serde::Deserialize;
use std::collections::{BTreeSet, HashSet};
use vanguard_postgres::{
    models::caller_groups,
    named_middleware::middleware_owners,
    revision,
    service_rules::{NamedMiddlewareRule, ServiceRules},
};

/// A version's complete rules: routes (with their replica groups, route plugins and
/// middleware chains), service plugins, upstream limits, the service's middleware chain,
/// and the named middleware it provides. Omitted limits take Kong's service defaults.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RulesInput {
    #[serde(default)]
    routes: Vec<RouteInput>,
    #[serde(default)]
    plugins: Vec<plugins::PluginInput>,
    /// The ordered middleware chain of every route that does not list its own.
    #[serde(default)]
    middleware: Vec<String>,
    /// Named middleware this service provides.
    #[serde(default)]
    provided_middleware: Vec<NamedMiddlewareInput>,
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

impl RulesInput {
    pub(super) fn omitted_preserve_hosts(&self) -> HashSet<String> {
        self.routes
            .iter()
            .filter(|route| route.omits_preserve_host())
            .map(|route| route.name.clone())
            .collect()
    }

    /// Validates every field, applies the defaults (a route without `listeners` gets
    /// `["proxy"]`), and returns the normalized document that is stored and hashed.
    pub(super) fn into_rules(self) -> Result<ServiceRules> {
        UpstreamLimits {
            retries: self.retries,
            connect_timeout_ms: self.connect_timeout_ms,
            write_timeout_ms: self.write_timeout_ms,
            read_timeout_ms: self.read_timeout_ms,
        }
        .validate()?;
        unique(
            self.routes.iter().map(|route| &route.name),
            "duplicate route name",
        )?;
        middleware_chain(&self.middleware)?;
        unique(
            self.provided_middleware
                .iter()
                .map(|provided| &provided.name),
            "duplicate provided middleware name",
        )?;
        let mut rules = ServiceRules {
            retries: self.retries,
            connect_timeout_ms: self.connect_timeout_ms,
            write_timeout_ms: self.write_timeout_ms,
            read_timeout_ms: self.read_timeout_ms,
            plugins: plugins::rules(self.plugins)?,
            routes: self
                .routes
                .into_iter()
                .map(RouteInput::into_rule)
                .collect::<Result<_>>()?,
            middleware: self.middleware,
            provided_middleware: self
                .provided_middleware
                .into_iter()
                .map(NamedMiddlewareInput::into_rule)
                .collect::<Result<_>>()?,
        };
        rules.normalize();
        Ok(rules)
    }
}

/// The most names one middleware chain may list: each adds a callback round trip to
/// every request.
const MAX_CHAIN: usize = 8;
const DEFAULT_MIDDLEWARE_TIMEOUT_MS: i32 = 1_000;
const MAX_MIDDLEWARE_TIMEOUT_MS: i32 = 600_000;
const MAX_FORWARD_HEADERS: usize = 32;
/// The longest callback path, `/_vanguard/` included.
const MAX_MIDDLEWARE_PATH_BYTES: usize = 256;
/// Callback paths start here, which the proxy never forwards client requests to.
const RESERVED_PREFIX: &str = "/_vanguard/";

/// A middleware chain: at most 8 distinct valid names. A name does not have to be
/// provided yet; an unprovided name answers `503` per request.
pub(super) fn middleware_chain(names: &[String]) -> Result<()> {
    if names.len() > MAX_CHAIN {
        return Err(Error::BadRequest(
            "a middleware chain lists at most 8 names",
        ));
    }
    if names.iter().any(|name| !valid_name(name)) {
        return Err(Error::BadRequest("invalid middleware name"));
    }
    unique(names, "a middleware chain lists a name twice")
}

/// A named middleware the service provides.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct NamedMiddlewareInput {
    name: String,
    /// Under `/_vanguard/`, where the proxy never forwards client requests.
    path: String,
    #[serde(default = "default_middleware_timeout")]
    timeout_ms: i32,
    #[serde(default)]
    forward_headers: Vec<String>,
    replica_groups: Vec<replica_groups::NamedGroup>,
}

fn default_middleware_timeout() -> i32 {
    DEFAULT_MIDDLEWARE_TIMEOUT_MS
}

impl NamedMiddlewareInput {
    /// Checks every field and returns the declaration with its headers normalized.
    fn into_rule(self) -> Result<NamedMiddlewareRule> {
        if !valid_name(&self.name) {
            return Err(Error::BadRequest("invalid middleware name"));
        }
        middleware_path(&self.path)?;
        let timeout_ms = timeout(self.timeout_ms)?;
        let forward_headers = header_names(self.forward_headers)?;
        if self.replica_groups.is_empty() {
            return Err(Error::BadRequest(
                "provided middleware needs at least one replica group",
            ));
        }
        replica_groups::validate_list(&self.replica_groups)?;
        Ok(NamedMiddlewareRule {
            name: self.name,
            path: self.path,
            timeout_ms,
            forward_headers,
            replica_groups: self
                .replica_groups
                .into_iter()
                .map(replica_groups::NamedGroup::into_rule)
                .collect(),
        })
    }
}

/// `/_vanguard/` followed by segments of `[A-Za-z0-9._~-]` separated by single slashes,
/// with no `.` or `..` segment, in at most 256 bytes.
fn middleware_path(path: &str) -> Result<()> {
    let valid = path.len() <= MAX_MIDDLEWARE_PATH_BYTES
        && path.strip_prefix(RESERVED_PREFIX).is_some_and(|rest| {
            rest.split('/').all(|segment| {
                !matches!(segment, "" | "." | "..")
                    && segment
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"._~-".contains(&b))
            })
        });
    if valid {
        Ok(())
    } else {
        Err(Error::BadRequest(
            "middleware path must be /_vanguard/ followed by segments of A-Z, a-z, 0-9, '.', '_', '~' or '-', at most 256 bytes",
        ))
    }
}

fn timeout(value: i32) -> Result<u32> {
    if (1..=MAX_MIDDLEWARE_TIMEOUT_MS).contains(&value) {
        Ok(value.unsigned_abs())
    } else {
        Err(Error::BadRequest("timeout_ms must be between 1 and 600000"))
    }
}

/// Lowercase, deduplicated, sorted, valid header names; at most 32.
fn header_names(names: Vec<String>) -> Result<Vec<String>> {
    if names.len() > MAX_FORWARD_HEADERS {
        return Err(Error::BadRequest(
            "forward_headers lists at most 32 headers",
        ));
    }
    let mut unique = BTreeSet::new();
    for name in names {
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| Error::BadRequest("forward_headers must be valid header names"))?;
        unique.insert(name.as_str().to_owned());
    }
    Ok(unique.into_iter().collect())
}

/// `Ok(())`, or the reason the whole version is rejected: rules that are valid on their
/// own but not against state other parties own.
///
/// - Every referenced caller group must exist; the check takes `FOR KEY SHARE` on them,
///   so none can be deleted before the transaction ends.
/// - No name the rules provide may be provided by another service's current version. The
///   check holds the revision row lock until commit, taken after `service_id`'s row lock,
///   so concurrent claims of one name run one at a time and only one service owns it.
pub(super) async fn check_global_state(
    tx: &DatabaseTransaction,
    service_id: &str,
    rules: &ServiceRules,
) -> Result<std::result::Result<(), String>> {
    let referenced: BTreeSet<&str> = rules
        .routes
        .iter()
        .filter_map(|route| route.caller_group_id.as_deref())
        .collect();
    if !referenced.is_empty() {
        let found: HashSet<String> = caller_groups::Entity::find()
            .select_only()
            .column(caller_groups::Column::Id)
            .filter(caller_groups::Column::Id.is_in(referenced.iter().copied()))
            .lock(LockType::KeyShare)
            .into_tuple::<String>()
            .all(tx)
            .await?
            .into_iter()
            .collect();
        if let Some(missing) = referenced.into_iter().find(|id| !found.contains(*id)) {
            return Ok(Err(format!("caller group {missing} does not exist")));
        }
    }
    if rules.provided_middleware.is_empty() {
        return Ok(Ok(()));
    }
    revision::lock(tx).await?;
    let names: Vec<&str> = rules
        .provided_middleware
        .iter()
        .map(|provided| provided.name.as_str())
        .collect();
    Ok(
        match middleware_owners(tx, &names, service_id).await?.first() {
            Some((name, owner)) => Err(format!(
                "middleware name {name} is provided by service {owner}"
            )),
            None => Ok(()),
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::controllers::Error;
    use serde_json::{Value, json};

    fn rules(body: Value) -> Result<ServiceRules> {
        serde_json::from_value::<RulesInput>(body)
            .expect("well-formed rules")
            .into_rules()
    }

    fn route(fields: Value) -> Value {
        let mut route = json!({"name": "orders", "replica_groups": [{"name": "default"}]});
        route
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        json!({"routes": [route]})
    }

    fn message(result: Result<ServiceRules>) -> String {
        match result {
            Err(Error::BadRequest(message)) => message.to_owned(),
            Err(Error::InvalidInput(message)) => message,
            Err(other) => panic!("unexpected error {other}"),
            Ok(rules) => panic!("accepted {rules:?}"),
        }
    }

    #[test]
    fn omitted_listeners_accept_every_configured_group() {
        let omitted = rules(route(json!({}))).unwrap();
        assert!(omitted.routes[0].listeners.is_empty());
    }

    #[test]
    fn listener_order_does_not_change_the_hash() {
        let a = rules(route(json!({"listeners": ["proxy_tls", "proxy"]}))).unwrap();
        let b = rules(route(json!({"listeners": ["proxy", "proxy_tls"]}))).unwrap();
        assert_eq!(a.routes[0].listeners, ["proxy", "proxy_tls"]);
        assert_eq!(a.hash(), b.hash());
        let internal = rules(route(json!({"listeners": ["internal"]}))).unwrap();
        assert_ne!(a.hash(), internal.hash());
    }

    #[test]
    fn listeners_must_be_a_non_empty_set_of_group_names() {
        assert_eq!(
            message(rules(route(json!({"listeners": []})))),
            "listeners must not be empty; omit it to accept every proxy group"
        );
        assert_eq!(
            rules(route(json!({"listeners": ["public"]})))
                .unwrap()
                .routes[0]
                .listeners,
            ["public"]
        );
        assert_eq!(
            message(rules(route(json!({"listeners": ["proxy", "proxy"]})))),
            "duplicate listener"
        );
    }

    /// A provider of `auth` with `fields` replacing its defaults.
    fn provider(fields: Value) -> Value {
        let mut provided = json!({
            "name": "auth",
            "path": "/_vanguard/middleware/auth",
            "replica_groups": [{"name": "default"}],
        });
        provided
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        json!({"provided_middleware": [provided]})
    }

    #[test]
    fn provided_middleware_takes_its_defaults() {
        let rules = rules(provider(json!({
            "forward_headers": ["Cookie", "authorization", "cookie"],
        })))
        .unwrap();
        let provided = &rules.provided_middleware[0];
        assert_eq!(provided.timeout_ms, 1_000);
        assert_eq!(provided.forward_headers, ["authorization", "cookie"]);
        assert_eq!(provided.replica_groups[0].priority, 0);
        assert_eq!(rules.group_names(), BTreeSet::from(["default"]));
    }

    #[test]
    fn invalid_provided_middleware_is_refused() {
        let cases = [
            (json!({"name": "not a name"}), "invalid middleware name"),
            (json!({"name": ""}), "invalid middleware name"),
            (
                json!({"timeout_ms": 0}),
                "timeout_ms must be between 1 and 600000",
            ),
            (
                json!({"timeout_ms": 600_001}),
                "timeout_ms must be between 1 and 600000",
            ),
            (
                json!({"forward_headers": vec!["x-a"; 33].iter().enumerate().map(|(i, _)| format!("x-{i}")).collect::<Vec<_>>()}),
                "forward_headers lists at most 32 headers",
            ),
            (
                json!({"forward_headers": ["bad header"]}),
                "forward_headers must be valid header names",
            ),
            (
                json!({"replica_groups": []}),
                "provided middleware needs at least one replica group",
            ),
            (
                json!({"replica_groups": [{"name": "a"}, {"name": "a", "priority": 1}]}),
                "duplicate replica group name",
            ),
        ];
        for (fields, expected) in cases {
            assert_eq!(
                message(rules(provider(fields.clone()))),
                expected,
                "{fields}"
            );
        }
        for path in [
            "/middleware/auth",
            "/_vanguard/",
            "/_vanguard",
            "/_vanguard//auth",
            "/_vanguard/auth/",
            "/_vanguard/../auth",
            "/_vanguard/./auth",
            "/_vanguard/a b",
            "/_vanguard/a%2Fb",
            "_vanguard/auth",
        ] {
            assert!(
                message(rules(provider(json!({"path": path})))).starts_with("middleware path"),
                "{path}"
            );
        }
        let longest = format!("/_vanguard/{}", "a".repeat(256 - 11));
        assert!(rules(provider(json!({"path": longest}))).is_ok());
        let oversized = format!("{longest}a");
        assert!(rules(provider(json!({"path": oversized}))).is_err());
        assert!(rules(provider(json!({"path": "/_vanguard/v1/auth.check~x"}))).is_ok());

        let twice = json!({"provided_middleware": [
            {"name": "auth", "path": "/_vanguard/a", "replica_groups": [{"name": "g"}]},
            {"name": "auth", "path": "/_vanguard/b", "replica_groups": [{"name": "g"}]},
        ]});
        assert_eq!(message(rules(twice)), "duplicate provided middleware name");
    }

    #[test]
    fn middleware_chains_are_short_distinct_lists_of_names() {
        let nine: Vec<String> = (0..9).map(|i| format!("m{i}")).collect();
        let eight = &nine[..8];
        assert!(rules(json!({"middleware": eight})).is_ok());
        assert!(rules(route(json!({"middleware": eight}))).is_ok());
        for chain in [
            json!(nine),
            json!(["auth", "audit", "auth"]),
            json!(["a b"]),
        ] {
            assert!(
                rules(json!({"middleware": chain.clone()})).is_err(),
                "{chain}"
            );
            assert!(
                rules(route(json!({"middleware": chain.clone()}))).is_err(),
                "{chain}"
            );
        }
        assert_eq!(
            message(rules(json!({"middleware": nine}))),
            "a middleware chain lists at most 8 names"
        );
        assert_eq!(
            message(rules(json!({"middleware": ["auth", "auth"]}))),
            "a middleware chain lists a name twice"
        );
        // A chain may name middleware no service provides yet.
        let unprovided = rules(json!({"middleware": ["auth"]})).unwrap();
        assert_eq!(unprovided.middleware, ["auth"]);
    }

    #[test]
    fn a_route_chain_is_absent_empty_or_its_own() {
        let inherit = rules(route(json!({}))).unwrap();
        let null = rules(route(json!({"middleware": null}))).unwrap();
        let off = rules(route(json!({"middleware": []}))).unwrap();
        let own = rules(route(json!({"middleware": ["auth", "admin-only"]}))).unwrap();
        assert_eq!(inherit.routes[0].middleware, None);
        assert_eq!(inherit, null);
        assert_eq!(off.routes[0].middleware, Some(Vec::new()));
        assert_eq!(
            own.routes[0].middleware.as_deref(),
            Some(&["auth".to_owned(), "admin-only".to_owned()][..])
        );
        assert_ne!(inherit.hash(), off.hash());
        assert_ne!(off.hash(), own.hash());
    }

    #[test]
    fn reordered_provided_middleware_hashes_the_same_and_reordered_chains_do_not() {
        let auth = json!({
            "name": "auth", "path": "/_vanguard/middleware/auth",
            "forward_headers": ["cookie", "authorization"],
            "replica_groups": [{"name": "b"}, {"name": "a", "priority": 1}],
        });
        let audit = json!({
            "name": "audit", "path": "/_vanguard/middleware/audit", "timeout_ms": 1000,
            "replica_groups": [{"name": "a"}],
        });
        let reordered_auth = json!({
            "name": "auth", "path": "/_vanguard/middleware/auth", "timeout_ms": 1000,
            "forward_headers": ["Authorization", "cookie"],
            "replica_groups": [{"name": "a", "priority": 1}, {"name": "b"}],
        });
        let first = rules(json!({
            "middleware": ["auth", "audit"],
            "provided_middleware": [auth, audit.clone()],
        }))
        .unwrap();
        let second = rules(json!({
            "middleware": ["auth", "audit"],
            "provided_middleware": [audit.clone(), reordered_auth],
        }))
        .unwrap();
        assert_eq!(first, second);
        assert_eq!(first.hash(), second.hash());
        let reversed = rules(json!({
            "middleware": ["audit", "auth"],
            "provided_middleware": [audit.clone()],
        }))
        .unwrap();
        let ordered = rules(json!({
            "middleware": ["auth", "audit"],
            "provided_middleware": [audit],
        }))
        .unwrap();
        assert_ne!(reversed.hash(), ordered.hash());
    }

    #[test]
    fn route_prefixes_under_the_reserved_path_are_refused() {
        for prefix in ["/_vanguard", "/_vanguard/tools", "/_vanguardian"] {
            assert_eq!(
                message(rules(route(json!({"path_prefix": prefix})))),
                "path_prefix must not start with /_vanguard, which Vanguard reserves",
                "{prefix}"
            );
        }
        // The comparison is literal; the proxy refuses encoded spellings per request.
        for prefix in ["/%5Fvanguard", "/api/_vanguard", "/_Vanguard"] {
            assert!(
                rules(route(json!({"path_prefix": prefix}))).is_ok(),
                "{prefix}"
            );
        }
    }

    #[test]
    fn omitted_limits_take_kong_defaults() {
        let omitted = rules(json!({})).unwrap();
        let explicit = rules(json!({
            "retries": 5,
            "connect_timeout_ms": 60000,
            "write_timeout_ms": 60000,
            "read_timeout_ms": 60000,
        }))
        .unwrap();
        assert_eq!(omitted, explicit);
        assert_eq!(omitted.hash(), explicit.hash());
        assert_eq!(
            message(rules(json!({"connect_timeout_ms": 0}))),
            "timeouts must be between 1 and 2147483647 milliseconds"
        );
        assert_eq!(
            message(rules(json!({"retries": 32768}))),
            "retries must be between 0 and 32767"
        );
    }

    #[test]
    fn plugin_configuration_is_normalized() {
        let omitted = rules(json!({"plugins": [{"name": "correlation-id"}]})).unwrap();
        let explicit = rules(json!({"plugins": [{
            "name": "correlation-id",
            "config": {"header_name": "Kong-Request-ID", "generator": "uuid#counter", "echo_downstream": false},
            "enabled": true,
        }]}))
        .unwrap();
        assert_eq!(omitted, explicit);
        assert_eq!(
            omitted.plugins[0].config,
            json!({"header_name": "Kong-Request-ID", "generator": "uuid#counter", "echo_downstream": false})
        );
    }

    #[test]
    fn invalid_rules_are_refused() {
        let duplicate_routes = json!({"routes": [{"name": "orders"}, {"name": "orders"}]});
        assert_eq!(message(rules(duplicate_routes)), "duplicate route name");
        let duplicate_plugins =
            json!({"plugins": [{"name": "correlation-id"}, {"name": "correlation-id"}]});
        assert_eq!(message(rules(duplicate_plugins)), "duplicate plugin name");
        let duplicate_route_plugins = route(json!({
            "plugins": [{"name": "cors"}, {"name": "cors", "enabled": false}],
        }));
        assert_eq!(
            message(rules(duplicate_route_plugins)),
            "duplicate plugin name"
        );
        assert!(
            message(rules(json!({"plugins": [{"name": "grpc-web"}]}))).contains("unknown plugin")
        );
        assert_eq!(
            message(rules(route(
                json!({"headers": {"X-Tenant": ["a"], "x-tenant": ["b"]}})
            ))),
            "matching header names must differ in more than case"
        );
        let duplicate_groups = route(json!({
            "replica_groups": [{"name": "default"}, {"name": "default", "priority": 1}],
        }));
        assert_eq!(
            message(rules(duplicate_groups)),
            "duplicate replica group name"
        );
        assert_eq!(
            message(rules(route(json!({"name": "not a name"})))),
            "invalid resource name"
        );
        for unknown in [
            json!({"routes": [], "chain": []}),
            route(json!({"service": "orders"})),
            json!({"provided_middleware": [{
                "name": "auth", "path": "/_vanguard/middleware/auth",
                "replica_groups": [{"name": "default"}], "secret": "x",
            }]}),
        ] {
            assert!(serde_json::from_value::<RulesInput>(unknown).is_err());
        }
    }

    #[test]
    fn same_rules_in_another_order_or_case_hash_the_same() {
        let first = rules(json!({"routes": [
            {"name": "checkout", "host": "Orders.Example", "headers": {"X-Tenant": ["b", "a"]},
             "methods": ["POST", "GET"], "replica_groups": [{"name": "b"}, {"name": "a"}]},
            {"name": "refunds"},
        ]}))
        .unwrap();
        let second = rules(json!({"routes": [
            {"name": "refunds"},
            {"name": "checkout", "host": "orders.example", "headers": {"x-tenant": ["a", "b"]},
             "methods": ["GET", "POST"], "replica_groups": [{"name": "a"}, {"name": "b"}]},
        ]}))
        .unwrap();
        assert_eq!(first.hash(), second.hash());
    }
}
