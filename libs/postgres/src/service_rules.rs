//! A service version's rules as one normalized document, with the canonical form and the
//! SHA-256 rules hash that tell two registrations of the same version apart.
//!
//! Admin validates registered rules, applies their defaults (including the `["proxy"]`
//! listener default), normalizes them here, and stores the document once per version.
//! The `0.0.0` backfill builds documents from legacy rows through the same code.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

/// Everything a service declares for one version: its routes (with their replica groups,
/// route plugins and middleware chains), its service plugins, its upstream limits, its
/// middleware chain, and the named middleware it provides.
///
/// A field added later must be left out of the document when unused (an `Option` that
/// stays `None`, or a list skipped when empty) and must read back as that value when
/// missing (`#[serde(default)]`), so stored documents keep their hash and still load.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ServiceRules {
    pub retries: u16,
    pub connect_timeout_ms: u32,
    pub write_timeout_ms: u32,
    pub read_timeout_ms: u32,
    pub plugins: Vec<PluginRule>,
    pub routes: Vec<RouteRule>,
    /// The ordered middleware chain of every route that does not list its own.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub middleware: Vec<String>,
    /// The named middleware this service provides, sorted by name.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub provided_middleware: Vec<NamedMiddlewareRule>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RouteRule {
    pub name: String,
    pub priority: i32,
    pub host: Option<String>,
    pub path_prefix: Option<String>,
    pub methods: Vec<String>,
    pub headers: BTreeMap<String, Vec<String>>,
    pub caller_group_id: Option<String>,
    pub strip_path: bool,
    pub strip_prefix: Option<String>,
    pub preserve_host: bool,
    /// Sorted and deduplicated. Never empty in a registered version: admin turns an
    /// omitted list into `["proxy"]`. Only the `0.0.0` backfill stores `[]`, which still
    /// accepts every listener.
    pub listeners: Vec<String>,
    pub replica_groups: Vec<ReplicaGroupRule>,
    pub plugins: Vec<PluginRule>,
    /// The route's own middleware chain, in order. `None` inherits the service chain;
    /// `Some([])` turns middleware off for the route.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub middleware: Option<Vec<String>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaGroupRule {
    pub name: String,
    pub priority: i32,
}

/// A named middleware a service provides. Its name is global: one service's current
/// version owns it at a time.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamedMiddlewareRule {
    pub name: String,
    /// The callback path under `/_vanguard/`, appended to each replica's base path.
    pub path: String,
    /// The whole budget of one callback, retry included.
    pub timeout_ms: u32,
    /// Request headers copied into each callback: lowercase, deduplicated and sorted.
    pub forward_headers: Vec<String>,
    /// The replica groups whose current replicas serve the callbacks, by name.
    pub replica_groups: Vec<ReplicaGroupRule>,
}

/// A built-in plugin with its normalized configuration.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PluginRule {
    pub name: String,
    pub config: Value,
    pub enabled: bool,
}

impl ServiceRules {
    /// Sorts every list by name and lowercases case-insensitive names, so equal rules
    /// written in another order or case have one form. Middleware chains keep their
    /// order, which is the order of the callbacks. Callers validate first.
    ///
    /// Applies no listener default: the backfill relies on `[]` staying `[]`.
    pub fn normalize(&mut self) {
        sort_by_name(&mut self.plugins, |plugin| &plugin.name);
        for route in &mut self.routes {
            route.normalize();
        }
        sort_by_name(&mut self.routes, |route| &route.name);
        for provided in &mut self.provided_middleware {
            for name in &mut provided.forward_headers {
                name.make_ascii_lowercase();
            }
            sort_unique(&mut provided.forward_headers);
            sort_by_name(&mut provided.replica_groups, |group| &group.name);
        }
        sort_by_name(&mut self.provided_middleware, |provided| &provided.name);
    }

    /// The document as UTF-8 JSON with object keys sorted by byte order at every level,
    /// `null` members left out, and no insignificant whitespace. Arrays keep their order.
    pub fn canonical_json(&self) -> Vec<u8> {
        let value = serde_json::to_value(self).expect("service rules serialize to JSON");
        let mut out = Vec::new();
        write_canonical(&value, &mut out);
        out
    }

    /// The SHA-256 of the canonical form.
    pub fn hash(&self) -> RulesHash {
        RulesHash::of(&self.canonical_json())
    }

    /// Every replica group name the routes and the provided middleware declare.
    pub fn group_names(&self) -> BTreeSet<&str> {
        let routes = self.routes.iter().flat_map(|route| &route.replica_groups);
        let middleware = self
            .provided_middleware
            .iter()
            .flat_map(|provided| &provided.replica_groups);
        routes
            .chain(middleware)
            .map(|group| group.name.as_str())
            .collect()
    }
}

impl RouteRule {
    fn normalize(&mut self) {
        if let Some(host) = &mut self.host {
            host.make_ascii_lowercase();
        }
        // Methods and header values match exactly, so their case is kept.
        sort_unique(&mut self.methods);
        sort_unique(&mut self.listeners);
        // Header names are case-insensitive. Admin refuses names that collide after
        // lowercasing; legacy rows that did are merged.
        for (name, values) in std::mem::take(&mut self.headers) {
            self.headers
                .entry(name.to_ascii_lowercase())
                .or_default()
                .extend(values);
        }
        for values in self.headers.values_mut() {
            sort_unique(values);
        }
        sort_by_name(&mut self.replica_groups, |group| &group.name);
        sort_by_name(&mut self.plugins, |plugin| &plugin.name);
    }
}

fn sort_by_name<T>(items: &mut [T], name: impl Fn(&T) -> &String) {
    items.sort_by(|a, b| name(a).cmp(name(b)));
}

fn sort_unique(values: &mut Vec<String>) {
    values.sort_unstable();
    values.dedup();
}

/// Writes `value` canonically. Strings and numbers are written as `serde_json` writes
/// them, so the result does not depend on `preserve_order` or on struct field order.
fn write_canonical(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Object(members) => {
            let mut members: Vec<_> = members
                .iter()
                .filter(|(_, value)| !value.is_null())
                .collect();
            members.sort_unstable_by(|(a, _), (b, _)| a.as_bytes().cmp(b.as_bytes()));
            out.push(b'{');
            for (position, (key, value)) in members.into_iter().enumerate() {
                if position > 0 {
                    out.push(b',');
                }
                write_leaf(&Value::String(key.clone()), out);
                out.push(b':');
                write_canonical(value, out);
            }
            out.push(b'}');
        }
        Value::Array(items) => {
            out.push(b'[');
            for (position, item) in items.iter().enumerate() {
                if position > 0 {
                    out.push(b',');
                }
                write_canonical(item, out);
            }
            out.push(b']');
        }
        leaf => write_leaf(leaf, out),
    }
}

fn write_leaf(value: &Value, out: &mut Vec<u8>) {
    serde_json::to_writer(out, value).expect("writing JSON to memory cannot fail");
}

/// The SHA-256 of a rules document's canonical form, as 64 lowercase hex digits.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct RulesHash(String);

impl RulesHash {
    pub fn of(canonical: &[u8]) -> Self {
        let digest = Sha256::digest(canonical);
        let mut hex = String::with_capacity(64);
        for byte in digest.iter() {
            hex.push(char::from(HEX[usize::from(byte >> 4)]));
            hex.push(char::from(HEX[usize::from(byte & 0x0f)]));
        }
        Self(hex)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

const HEX: &[u8; 16] = b"0123456789abcdef";

impl fmt::Display for RulesHash {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn route(name: &str) -> RouteRule {
        RouteRule {
            name: name.into(),
            priority: 0,
            host: None,
            path_prefix: Some(format!("/{name}")),
            methods: Vec::new(),
            headers: BTreeMap::new(),
            caller_group_id: None,
            strip_path: false,
            strip_prefix: None,
            preserve_host: false,
            listeners: vec!["proxy".into()],
            replica_groups: vec![ReplicaGroupRule {
                name: "default".into(),
                priority: 0,
            }],
            plugins: Vec::new(),
            middleware: None,
        }
    }

    fn plugin(name: &str, config: Value) -> PluginRule {
        PluginRule {
            name: name.into(),
            config,
            enabled: true,
        }
    }

    fn rules(routes: Vec<RouteRule>) -> ServiceRules {
        ServiceRules {
            retries: 5,
            connect_timeout_ms: 60_000,
            write_timeout_ms: 60_000,
            read_timeout_ms: 60_000,
            plugins: Vec::new(),
            routes,
            middleware: Vec::new(),
            provided_middleware: Vec::new(),
        }
    }

    fn provided(name: &str, groups: &[(&str, i32)]) -> NamedMiddlewareRule {
        NamedMiddlewareRule {
            name: name.into(),
            path: format!("/_vanguard/middleware/{name}"),
            timeout_ms: 1_000,
            forward_headers: vec!["cookie".into(), "authorization".into()],
            replica_groups: groups
                .iter()
                .map(|&(name, priority)| ReplicaGroupRule {
                    name: name.into(),
                    priority,
                })
                .collect(),
        }
    }

    fn normalized(mut rules: ServiceRules) -> ServiceRules {
        rules.normalize();
        rules
    }

    #[test]
    fn reordered_or_recased_rules_hash_the_same() {
        let mut checkout = route("checkout");
        checkout.host = Some("Orders.Example".into());
        checkout.methods = vec!["POST".into(), "GET".into(), "GET".into()];
        checkout.listeners = vec!["proxy_tls".into(), "proxy".into()];
        checkout.headers = BTreeMap::from([("X-Tenant".into(), vec!["b".into(), "a".into()])]);
        checkout.replica_groups.push(ReplicaGroupRule {
            name: "backup".into(),
            priority: -1,
        });
        checkout.plugins = vec![
            plugin("rate-limiting", json!({"minute": 5})),
            plugin("cors", json!({"origins": ["*"]})),
        ];
        let mut first = rules(vec![checkout.clone(), route("refunds")]);
        first.plugins = vec![
            plugin("request-transformer", json!({})),
            plugin("correlation-id", json!({})),
        ];

        let mut recased = checkout;
        recased.host = Some("orders.example".into());
        recased.methods = vec!["GET".into(), "POST".into()];
        recased.listeners = vec!["proxy".into(), "proxy_tls".into(), "proxy".into()];
        recased.headers = BTreeMap::from([("x-tenant".into(), vec!["a".into(), "b".into()])]);
        recased.replica_groups.reverse();
        recased.plugins.reverse();
        let mut second = rules(vec![route("refunds"), recased]);
        second.plugins = first.plugins.iter().rev().cloned().collect();

        let (first, second) = (normalized(first), normalized(second));
        assert_eq!(first, second);
        assert_eq!(first.hash(), second.hash());
        assert_eq!(first.routes[0].listeners, ["proxy", "proxy_tls"]);
        assert_eq!(first.routes[0].host.as_deref(), Some("orders.example"));
        assert_eq!(first.routes[0].methods, ["GET", "POST"]);
    }

    #[test]
    fn distinct_rules_hash_differently() {
        let base = normalized(rules(vec![route("checkout")]));
        let mut priority = base.clone();
        priority.routes[0].priority = 10;
        let mut method = base.clone();
        method.routes[0].methods = vec!["get".into()];
        let mut upper = base.clone();
        upper.routes[0].methods = vec!["GET".into()];
        let mut limits = base.clone();
        limits.retries = 4;
        let mut extra = base.clone();
        extra.routes.push(route("refunds"));
        let hashes: BTreeSet<_> = [&base, &priority, &method, &upper, &limits, &extra]
            .into_iter()
            .map(|rules| rules.hash().as_str().to_owned())
            .collect();
        assert_eq!(hashes.len(), 6);
    }

    #[test]
    fn null_members_do_not_change_the_canonical_form() {
        let rules = normalized(rules(vec![route("checkout")]));
        let mut value = serde_json::to_value(&rules).unwrap();
        // A field a later change adds as an `Option`, unused here.
        value["routes"][0]["middleware"] = Value::Null;
        value["provided_middleware"] = Value::Null;
        let mut out = Vec::new();
        write_canonical(&value, &mut out);
        assert_eq!(out, rules.canonical_json());
        assert!(!String::from_utf8(out).unwrap().contains("null"));
    }

    #[test]
    fn normalize_keeps_an_empty_listener_list() {
        let mut every = route("legacy");
        every.listeners = Vec::new();
        let mut doubled = route("doubled");
        doubled.listeners = vec!["proxy_tls".into(), "proxy".into(), "proxy_tls".into()];
        let rules = normalized(rules(vec![every, doubled]));
        assert_eq!(rules.routes[0].listeners, ["proxy", "proxy_tls"]);
        assert!(rules.routes[1].listeners.is_empty());
        assert!(
            String::from_utf8(rules.canonical_json())
                .unwrap()
                .contains(r#""listeners":[],"#)
        );
    }

    #[test]
    fn provided_middleware_is_sorted_but_chains_keep_their_order() {
        let mut first = rules(vec![route("checkout")]);
        first.provided_middleware = vec![
            provided("auth", &[("b", 0), ("a", 1)]),
            provided("audit", &[("a", 0)]),
        ];
        first.middleware = vec!["auth".into(), "audit".into()];
        let mut second = first.clone();
        second.provided_middleware.reverse();
        second.provided_middleware[1].replica_groups.reverse();
        second.provided_middleware[1].forward_headers =
            vec!["Authorization".into(), "cookie".into(), "cookie".into()];
        let (first, second) = (normalized(first), normalized(second));
        assert_eq!(first, second);
        assert_eq!(first.hash(), second.hash());
        assert_eq!(first.provided_middleware[0].name, "audit");
        assert_eq!(
            first.provided_middleware[1].forward_headers,
            ["authorization", "cookie"]
        );

        let mut reordered = first.clone();
        reordered.middleware.reverse();
        assert_ne!(normalized(reordered).hash(), first.hash());
    }

    #[test]
    fn an_absent_route_chain_differs_from_an_empty_one() {
        let inherit = normalized(rules(vec![route("checkout")]));
        let mut off = inherit.clone();
        off.routes[0].middleware = Some(Vec::new());
        let mut own = inherit.clone();
        own.routes[0].middleware = Some(vec!["auth".into()]);
        let hashes: BTreeSet<_> = [&inherit, &off, &own]
            .into_iter()
            .map(|rules| rules.hash().as_str().to_owned())
            .collect();
        assert_eq!(hashes.len(), 3);
        assert!(
            String::from_utf8(off.canonical_json())
                .unwrap()
                .contains(r#""middleware":[]"#)
        );
    }

    #[test]
    fn documents_stored_before_middleware_still_load() {
        let rules = normalized(rules(vec![route("checkout")]));
        let stored = serde_json::to_value(&rules).unwrap();
        assert!(stored.get("middleware").is_none(), "{stored}");
        assert!(stored.get("provided_middleware").is_none(), "{stored}");
        assert!(stored["routes"][0].get("middleware").is_none(), "{stored}");
        let loaded: ServiceRules = serde_json::from_value(stored).unwrap();
        assert_eq!(loaded, rules);
    }

    #[test]
    fn group_names_include_provided_middleware() {
        let mut rules = rules(vec![route("checkout")]);
        rules.provided_middleware = vec![provided("auth", &[("auth-replicas", 0)])];
        assert_eq!(
            rules.group_names(),
            BTreeSet::from(["auth-replicas", "default"])
        );
    }

    #[test]
    fn group_names_cover_every_route() {
        let mut backup = route("refunds");
        backup.replica_groups = vec![ReplicaGroupRule {
            name: "backup".into(),
            priority: 0,
        }];
        let rules = rules(vec![route("checkout"), backup]);
        assert_eq!(rules.group_names(), BTreeSet::from(["backup", "default"]));
    }

    #[test]
    fn a_fixed_vector_pins_the_canonical_bytes_and_the_hash() {
        let mut rules = rules(vec![route("orders")]);
        rules.plugins = vec![plugin("cors", json!({"origins": ["*"]}))];
        let rules = normalized(rules);
        let canonical = concat!(
            r#"{"connect_timeout_ms":60000,"plugins":[{"config":{"origins":["*"]},"enabled":true,"name":"cors"}],"#,
            r#""read_timeout_ms":60000,"retries":5,"routes":[{"headers":{},"listeners":["proxy"],"methods":[],"#,
            r#""name":"orders","path_prefix":"/orders","plugins":[],"preserve_host":false,"priority":0,"#,
            r#""replica_groups":[{"name":"default","priority":0}],"strip_path":false}],"write_timeout_ms":60000}"#,
        );
        assert_eq!(
            String::from_utf8(rules.canonical_json()).unwrap(),
            canonical
        );
        assert_eq!(rules.hash().as_str(), PINNED_HASH);
    }

    /// `printf '%s' "$canonical" | shasum -a 256` for the vector above.
    const PINNED_HASH: &str = "e758dcf626b54957159334553be83fb55b77eb3f12d7a48362c2a252c6d6f627";
}
