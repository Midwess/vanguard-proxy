//! Default rows for tests; literals override the fields they care about with struct update.

use crate::pipeline::exchange::Client;
use vanguard_postgres::models::{
    replica_group_memberships, replicas, routes, services, signing_keys,
};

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
        readiness_path: None,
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

/// RFC 8032 section 7.1, test 1: the seed and public key the worked-example hello uses.
pub const SIGNING_SEED: [u8; 32] =
    hex32("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60");
pub const SIGNING_PUBLIC_KEY: [u8; 32] =
    hex32("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a");
/// [`SIGNING_PUBLIC_KEY`] as admin serves it: base64url without padding.
pub const SIGNING_PUBLIC_KEY_BASE64: &str = "11qYAYKxCrfVS_7TyWQHOg7hcvPapiMlrwIaaPcHURo";

/// The active signing key every test snapshot carries: generation 1 with the RFC 8032 test
/// key, stored as the PKCS#8 v2 document the migration writes.
pub fn signing_key_row() -> signing_keys::Model {
    signing_keys::Model {
        id: "01JF3Q8Y6T2N4B7C9D1E5G8H2K".into(),
        generation: 1,
        algorithm: "ed25519".into(),
        public_key: SIGNING_PUBLIC_KEY.to_vec(),
        private_key: pkcs8_v2(&SIGNING_SEED, &SIGNING_PUBLIC_KEY),
        created_at: "2026-12-16T09:00:00+00:00"
            .parse()
            .expect("an RFC 3339 time"),
        retired_at: None,
    }
}

/// The PKCS#8 v2 (RFC 5958) document ring writes for an ed25519 key: version 1, the
/// algorithm `1.3.101.112`, the seed, and the public key.
pub fn pkcs8_v2(seed: &[u8; 32], public_key: &[u8; 32]) -> Vec<u8> {
    let mut document = vec![
        0x30, 0x53, 0x02, 0x01, 0x01, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04,
        0x20,
    ];
    document.extend_from_slice(seed);
    document.extend_from_slice(&[0xa1, 0x23, 0x03, 0x21, 0x00]);
    document.extend_from_slice(public_key);
    document
}

const fn hex32(text: &str) -> [u8; 32] {
    const fn digit(byte: u8) -> u8 {
        match byte {
            b'0'..=b'9' => byte - b'0',
            b'a'..=b'f' => byte - b'a' + 10,
            _ => panic!("lowercase hex"),
        }
    }
    let text = text.as_bytes();
    assert!(text.len() == 64);
    let mut bytes = [0; 32];
    let mut index = 0;
    while index < 32 {
        bytes[index] = digit(text[2 * index]) << 4 | digit(text[2 * index + 1]);
        index += 1;
    }
    bytes
}
