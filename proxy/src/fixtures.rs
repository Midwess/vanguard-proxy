//! Default rows for tests; literals override the fields they care about with struct update.

use crate::pipeline::exchange::Client;
use vanguard_postgres::models::{routes, services};

pub fn service() -> services::Model {
    services::Model {
        id: "service".into(),
        name: "service".into(),
        retries: 5,
        connect_timeout_ms: 60_000,
        write_timeout_ms: 60_000,
        read_timeout_ms: 60_000,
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
