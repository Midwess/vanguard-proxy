//! Reads connection hellos in tests the way a replica does: the PROXY v2 header, its
//! address block and the hello TLV, and whether the RFC 8032 test key every test snapshot
//! signs with verifies it. Test upstreams call [`read_hello`] before serving HTTP.

use super::{HELLO_FORMAT, HELLO_TLV, PROXY_V2_SIGNATURE, SIGNATURE_LEN};
use crate::fixtures::SIGNING_PUBLIC_KEY;
use ring::signature::{ED25519, UnparsedPublicKey};
use serde_json::Value;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use tokio::io::{AsyncRead, AsyncReadExt};

/// A verified hello's fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReceivedHello {
    pub source: SocketAddr,
    pub destination: SocketAddr,
    pub key_generation: u32,
    pub signed_at: u64,
    pub service: String,
    pub replica: String,
    /// Whether the signature verifies with the fixture key. Tests against the migrated
    /// database key see `false`; the real SDK checks those.
    pub fixture_signed: bool,
}

/// Reads exactly one hello from `stream`, leaving the bytes after it unread. Panics with
/// the reason when the hello is missing or malformed.
pub async fn read_hello<S: AsyncRead + Unpin>(stream: &mut S) -> ReceivedHello {
    let mut header = [0; 16];
    stream
        .read_exact(&mut header)
        .await
        .expect("a connection hello");
    assert_eq!(header[..12], PROXY_V2_SIGNATURE, "not a PROXY v2 header");
    assert_eq!(header[12], 0x21, "version 2, command PROXY");
    let length = usize::from(u16::from_be_bytes([header[14], header[15]]));
    let mut rest = vec![0; length];
    stream.read_exact(&mut rest).await.expect("the whole hello");
    let mut preamble = header.to_vec();
    preamble.extend_from_slice(&rest);
    decode(&preamble)
}

/// Like [`read_hello`], but `None` when the peer closed before a whole header arrived,
/// as a health probe does.
pub async fn try_read_hello<S: AsyncRead + Unpin>(stream: &mut S) -> Option<ReceivedHello> {
    let mut header = [0; 16];
    stream.read_exact(&mut header).await.ok()?;
    let length = usize::from(u16::from_be_bytes([header[14], header[15]]));
    let mut rest = vec![0; length];
    stream.read_exact(&mut rest).await.ok()?;
    let mut preamble = header.to_vec();
    preamble.extend_from_slice(&rest);
    Some(decode(&preamble))
}

/// What the SDK writes before closing a connection whose hello it refused for `reason`.
pub fn refusal(reason: u8) -> [u8; super::REFUSAL_LEN] {
    let mut refusal = [0; super::REFUSAL_LEN];
    refusal[..super::REFUSAL_PREFIX.len()].copy_from_slice(&super::REFUSAL_PREFIX);
    refusal[super::REFUSAL_PREFIX.len()] = reason;
    refusal
}

/// Parses a whole preamble.
pub fn decode(preamble: &[u8]) -> ReceivedHello {
    let (signed, signature) = preamble.split_at(preamble.len() - SIGNATURE_LEN);
    let fixture_signed = UnparsedPublicKey::new(&ED25519, SIGNING_PUBLIC_KEY)
        .verify(signed, signature)
        .is_ok();
    let body = &signed[16..];
    let (source, destination, tlv) = match preamble[13] {
        0x11 => {
            let ip = |at: usize| {
                IpAddr::V4(Ipv4Addr::new(
                    body[at],
                    body[at + 1],
                    body[at + 2],
                    body[at + 3],
                ))
            };
            let port = |at: usize| u16::from_be_bytes([body[at], body[at + 1]]);
            (
                SocketAddr::new(ip(0), port(8)),
                SocketAddr::new(ip(4), port(10)),
                &body[12..],
            )
        }
        0x21 => {
            let ip = |at: usize| {
                IpAddr::V6(Ipv6Addr::from(
                    <[u8; 16]>::try_from(&body[at..at + 16]).unwrap(),
                ))
            };
            let port = |at: usize| u16::from_be_bytes([body[at], body[at + 1]]);
            (
                SocketAddr::new(ip(0), port(32)),
                SocketAddr::new(ip(16), port(34)),
                &body[36..],
            )
        }
        family => panic!("unexpected address family {family:#x}"),
    };
    assert_eq!(tlv[0], HELLO_TLV);
    let value = &tlv[3..];
    assert_eq!(value[0], HELLO_FORMAT);
    let key_generation = u32::from_be_bytes(value[1..5].try_into().unwrap());
    let signed_at = u64::from_be_bytes(value[5..13].try_into().unwrap());
    let service_length = usize::from(u16::from_be_bytes([value[13], value[14]]));
    let service = &value[15..15 + service_length];
    let replica_at = 15 + service_length;
    let replica_length = usize::from(u16::from_be_bytes([
        value[replica_at],
        value[replica_at + 1],
    ]));
    let replica = &value[replica_at + 2..replica_at + 2 + replica_length];
    assert_eq!(
        replica_at + 2 + replica_length,
        value.len(),
        "one TLV, nothing after it"
    );
    ReceivedHello {
        source,
        destination,
        key_generation,
        signed_at,
        service: String::from_utf8(service.to_vec()).unwrap(),
        replica: String::from_utf8(replica.to_vec()).unwrap(),
        fixture_signed,
    }
}

/// The fixture key as admin publishes it.
pub fn published_key() -> Value {
    serde_json::json!({
        "generation": 1,
        "algorithm": "ed25519",
        "public_key": crate::fixtures::SIGNING_PUBLIC_KEY_BASE64,
        "created_at": "2026-12-16T09:00:00+00:00",
    })
}

/// Registers `replica` of `service` at `version`, providing `provides`, the way an app
/// does at startup. A stand-in admin answers the registration and `GET /signing-keys`
/// with the fixture key.
pub async fn sdk_registration(
    service: &str,
    version: &str,
    replica: &str,
    provides: &[&str],
) -> (vanguard_sdk::AdminClient, vanguard_sdk::Registration) {
    use axum::{
        Router,
        routing::{get, put},
    };
    let keys = || {
        (
            [("content-type", "application/json")],
            serde_json::json!({"data": [published_key()]}).to_string(),
        )
    };
    let version_stored = version.to_owned();
    let registered = move || {
        let version = version_stored.clone();
        async move {
            (
                [("content-type", "application/json")],
                serde_json::json!({
                    "status": "current",
                    "version": version,
                    "current_version": version,
                    "signing_keys": [published_key()],
                })
                .to_string(),
            )
        }
    };
    let app = Router::new()
        .route("/services/{service}/replicas/{replica}", put(registered))
        .route("/signing-keys", get(move || async move { keys() }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let admin = vanguard_sdk::AdminClient::new(&url, replica).unwrap();
    let group = vanguard_sdk::ReplicaGroupDefinition {
        name: "default".into(),
        priority: 0,
    };
    let rules = vanguard_sdk::ServiceRules {
        provided_middleware: provides
            .iter()
            .map(|name| vanguard_sdk::NamedMiddleware::new(*name, vec![group.clone()]))
            .collect(),
        ..vanguard_sdk::ServiceRules::default()
    };
    let definition = vanguard_sdk::ReplicaDefinition {
        destination: vanguard_sdk::ReplicaDestination::url("http://127.0.0.1:9/"),
        weight: 1,
        groups: vec!["default".into()],
        readiness_path: None,
    };
    let registration = admin
        .register(service, version, &rules, &definition)
        .await
        .unwrap();
    (admin, registration)
}
