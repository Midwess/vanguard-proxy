//! The service rules of a startup registration: their wire format, validation, defaults,
//! and the check against global state that can reject a whole version.

use super::{
    Result, plugins,
    routes::RouteInput,
    services::{UpstreamLimits, default_retries, default_timeout},
    unique,
};
use sea_orm::{
    ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, QuerySelect, sea_query::LockType,
};
use serde::Deserialize;
use std::collections::{BTreeSet, HashSet};
use vanguard_postgres::{models::caller_groups, service_rules::ServiceRules};

/// A version's complete rules: routes (with their replica groups and route plugins),
/// service plugins, and upstream limits. Omitted limits take Kong's service defaults.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RulesInput {
    #[serde(default)]
    routes: Vec<RouteInput>,
    #[serde(default)]
    plugins: Vec<plugins::PluginInput>,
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
        };
        rules.normalize();
        Ok(rules)
    }
}

/// `Ok(())`, or the reason the whole version is rejected: rules that are valid on their
/// own but not against state other parties own. Here, every referenced caller group must
/// exist; the check takes `FOR KEY SHARE` on them, so none can be deleted before the
/// transaction ends.
///
/// named-middleware adds its middleware name ownership check here, with the service ID
/// so a service's own names are not counted against it.
pub(super) async fn check_global_state(
    tx: &DatabaseTransaction,
    rules: &ServiceRules,
) -> Result<std::result::Result<(), String>> {
    let referenced: BTreeSet<&str> = rules
        .routes
        .iter()
        .filter_map(|route| route.caller_group_id.as_deref())
        .collect();
    if referenced.is_empty() {
        return Ok(Ok(()));
    }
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
    Ok(
        match referenced.into_iter().find(|id| !found.contains(*id)) {
            Some(missing) => Err(format!("caller group {missing} does not exist")),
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
    fn omitted_listeners_are_the_internal_listener() {
        let omitted = rules(route(json!({}))).unwrap();
        let explicit = rules(route(json!({"listeners": ["proxy"]}))).unwrap();
        assert_eq!(omitted.routes[0].listeners, ["proxy"]);
        assert_eq!(omitted, explicit);
        assert_eq!(omitted.hash(), explicit.hash());
    }

    #[test]
    fn listener_order_does_not_change_the_hash() {
        let a = rules(route(json!({"listeners": ["proxy_tls", "proxy"]}))).unwrap();
        let b = rules(route(json!({"listeners": ["proxy", "proxy_tls"]}))).unwrap();
        assert_eq!(a.routes[0].listeners, ["proxy", "proxy_tls"]);
        assert_eq!(a.hash(), b.hash());
        let internal = rules(route(json!({}))).unwrap();
        assert_ne!(a.hash(), internal.hash());
    }

    #[test]
    fn listeners_must_be_a_non_empty_set_of_known_names() {
        assert_eq!(
            message(rules(route(json!({"listeners": []})))),
            "listeners must not be empty; omit it for the internal listener"
        );
        assert_eq!(
            message(rules(route(json!({"listeners": ["public"]})))),
            "listeners must be proxy or proxy_tls"
        );
        assert_eq!(
            message(rules(route(json!({"listeners": ["proxy", "proxy"]})))),
            "duplicate listener"
        );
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
            json!({"routes": [], "middleware": []}),
            route(json!({"service": "orders"})),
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
            {"name": "refunds", "listeners": ["proxy"]},
            {"name": "checkout", "host": "orders.example", "headers": {"x-tenant": ["a", "b"]},
             "methods": ["GET", "POST"], "replica_groups": [{"name": "a"}, {"name": "b"}]},
        ]}))
        .unwrap();
        assert_eq!(first.hash(), second.hash());
    }
}
