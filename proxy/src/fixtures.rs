//! Default rows for tests; literals override the fields they care about with struct update.

use crate::pipeline::exchange::Client;
use vanguard_postgres::models::{replica_group_memberships, replicas, routes, services};

/// The version the fixture service and its replicas run.
pub const VERSION: &str = "1.0.0";
const RULES_HASH: &str = "e758dcf626b54957159334553be83fb55b77eb3f12d7a48362c2a252c6d6f627";

pub fn service() -> services::Model {
    services::Model {
        id: "service".into(),
        name: "service".into(),
        retries: 5,
        connect_timeout_ms: 60_000,
        write_timeout_ms: 60_000,
        read_timeout_ms: 60_000,
        current_version: Some(VERSION.into()),
    }
}

/// A `current` replica of the fixture service at an unroutable documentation URL.
pub fn replica() -> replicas::Model {
    replicas::Model {
        service_id: "service".into(),
        id: "replica".into(),
        ip: None,
        url: "http://192.0.2.1:9/".into(),
        weight: 1,
        version: VERSION.into(),
        groups: Vec::new(),
        rules_hash: RULES_HASH.into(),
        status: "current".into(),
    }
}

/// The fixture replica's membership in group `group`.
pub fn membership() -> replica_group_memberships::Model {
    replica_group_memberships::Model {
        service_id: "service".into(),
        replica_id: "replica".into(),
        replica_group_id: "group".into(),
    }
}

pub fn route() -> routes::Model {
    routes::Model {
        id: "route".into(),
        service_id: "service".into(),
        name: "route".into(),
        priority: 0,
        host: None,
        path_prefix: None,
        methods: Vec::new(),
        headers: serde_json::json!({}),
        caller_group_id: None,
        strip_path: false,
        preserve_host: false,
        listeners: Vec::new(),
        strip_prefix: None,
    }
}

/// A cleartext-listener client at a documentation address.
pub fn client() -> Client {
    "192.0.2.10"
        .parse::<std::net::IpAddr>()
        .expect("a valid address")
        .into()
}
