//! Middleware providers for tests: provider services with their current versions, named
//! middleware declarations and replicas, and consumers' chains.

use serde_json::{Value, json};
use vanguard_postgres::{
    models::{replicas, service_versions, services},
    routing::SnapshotRows,
};

/// The version every test provider and consumer runs.
const VERSION: &str = crate::fixtures::VERSION;

/// A provider service: its declarations and its replicas.
pub(crate) struct Provider {
    /// The provider service's ID and name.
    pub service: String,
    /// Declarations in their stored form; see [`declaration`].
    pub provides: Vec<Value>,
    /// Replicas as `(id, url, weight, status)`, in group `default`.
    pub replicas: Vec<(String, String, i32, &'static str)>,
    /// The provider service's connect timeout, which callbacks use too.
    pub connect_timeout_ms: i32,
}

impl Provider {
    /// `service` provides `name` at its default path, with [`declaration`]'s settings,
    /// served by one current replica of weight 1 at each of `urls`, named `r0`, `r1`, ….
    pub fn new(service: &str, name: &str, urls: impl IntoIterator<Item = String>) -> Self {
        Self {
            service: service.into(),
            provides: vec![declaration(name, 200, &["authorization"])],
            replicas: urls
                .into_iter()
                .enumerate()
                .map(|(index, url)| (format!("r{index}"), url, 1, "current"))
                .collect(),
            connect_timeout_ms: crate::fixtures::service().connect_timeout_ms,
        }
    }

    /// Adds the provider's service, current version and replicas to `rows`.
    pub fn add_to(&self, rows: &mut SnapshotRows) {
        rows.services.push(services::Model {
            id: self.service.clone(),
            name: self.service.clone(),
            connect_timeout_ms: self.connect_timeout_ms,
            ..crate::fixtures::service()
        });
        rows.current_versions.push(version(
            &self.service,
            json!({"provided_middleware": self.provides}),
        ));
        for (id, url, weight, status) in &self.replicas {
            rows.replicas.push(replicas::Model {
                readiness_path: None,
                service_id: self.service.clone(),
                id: id.clone(),
                url: url.clone(),
                weight: *weight,
                groups: vec!["default".into()],
                status: (*status).into(),
                ..crate::fixtures::replica()
            });
        }
    }
}

/// A stored declaration of `name` at `/_vanguard/middleware/{name}`, served by group
/// `default`.
pub(crate) fn declaration(name: &str, timeout_ms: u32, forward_headers: &[&str]) -> Value {
    json!({
        "name": name,
        "path": format!("/_vanguard/middleware/{name}"),
        "timeout_ms": timeout_ms,
        "forward_headers": forward_headers,
        "replica_groups": [{"name": "default", "priority": 0}],
    })
}

/// `service`'s current version with the stored rules `rules`; only its middleware fields
/// are read.
pub(crate) fn version(service: &str, rules: Value) -> service_versions::Model {
    service_versions::Model {
        service_id: service.into(),
        version: VERSION.into(),
        rules,
        rules_hash: String::new(),
        withdrawn: false,
    }
}
