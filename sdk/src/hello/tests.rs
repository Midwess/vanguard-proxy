//! Every check with an injected clock, against hellos made with the RFC 8032 test key,
//! including the worked example that `vanguard-proxy` writes byte for byte.

use super::*;
use crate::admin::{GatewayPublicKey, ReplicaStatus};
use ring::signature::Ed25519KeyPair;
use std::cell::Cell;

const PUBLIC_KEY_BASE64: &str = "11qYAYKxCrfVS_7TyWQHOg7hcvPapiMlrwIaaPcHURo";
const T: u64 = 1_765_843_200;

/// Source `10.0.0.5:51234`, destination `10.0.0.9:8080`, `orders@1.8.0`, `orders-7f9c`,
/// key generation 1, signed at `T`: pinned in `vanguard-proxy`'s tests too.
const WORKED_EXAMPLE_HEX: &str = concat!(
    "0d0a0d0a000d0a515549540a2111007",
    "70a0000050a000009c8221f90e000680100000001000000006940a100000c",
    "6f726465727340312e382e30000b6f72646572732d37663963",
    "5febe6968a5cd01739374bcfb2f0e852d0c9d791b0b85d05681a406e398fda19",
    "bb60357d1d6abbe37b41db3f6872f9eafed5312e41ac350b7c34e46965df3f00",
);

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&text[index..index + 2], 16).unwrap())
        .collect()
}

fn key_pair() -> Ed25519KeyPair {
    Ed25519KeyPair::from_seed_and_public_key(
        &unhex("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60"),
        &unhex("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"),
    )
    .unwrap()
}

thread_local! {
    /// The verifier's clock in these tests; each test runs on its own thread.
    static NOW: Cell<u64> = const { Cell::new(T + 10) };
}

fn now() -> u64 {
    NOW.get()
}

fn at(seconds: u64) {
    NOW.set(seconds);
}

fn registration(service: &str, version: &str, replica: &str) -> Registration {
    Registration {
        status: ReplicaStatus::Current,
        version: version.into(),
        current_version: Some(version.into()),
        reason: None,
        signing_keys: vec![GatewayPublicKey {
            generation: 1,
            algorithm: "ed25519".into(),
            public_key: PUBLIC_KEY_BASE64.into(),
            created_at: "2026-12-16T09:00:00+00:00".into(),
        }],
        gateway: None,
        readiness: None,
        endpoint: None,
        service: service.into(),
        replica_id: replica.into(),
        provided_middleware: Vec::new(),
    }
}

fn orders() -> HelloVerifier {
    // Nothing listens on the discard port: a refetch fails at once.
    let admin = AdminClient::new("http://127.0.0.1:9", "orders-7f9c").unwrap();
    HelloVerifier::new(&admin, &registration("orders", "1.8.0", "orders-7f9c"))
        .unwrap()
        .with_clock(now)
}

fn address(text: &str) -> SocketAddr {
    text.parse().unwrap()
}

const VANGUARD: &str = "10.0.0.5:51234";
const REPLICA: &str = "10.0.0.9:8080";

/// A hello the way Vanguard writes one, from its own description, not the proxy's code.
struct Hello<'a> {
    source: &'a str,
    destination: &'a str,
    generation: u32,
    signed_at: u64,
    service: &'a str,
    replica: &'a str,
}

impl Default for Hello<'_> {
    fn default() -> Self {
        Self {
            source: VANGUARD,
            destination: REPLICA,
            generation: 1,
            signed_at: T,
            service: "orders@1.8.0",
            replica: "orders-7f9c",
        }
    }
}

impl Hello<'_> {
    fn encode(&self) -> Vec<u8> {
        let (source, destination) = (address(self.source), address(self.destination));
        let mut fields = vec![HELLO_FORMAT];
        fields.extend_from_slice(&self.generation.to_be_bytes());
        fields.extend_from_slice(&self.signed_at.to_be_bytes());
        for text in [self.service, self.replica] {
            fields.extend_from_slice(&(text.len() as u16).to_be_bytes());
            fields.extend_from_slice(text.as_bytes());
        }
        let mut addresses = Vec::new();
        let family = match (source.ip(), destination.ip()) {
            (IpAddr::V4(from), IpAddr::V4(to)) => {
                addresses.extend_from_slice(&from.octets());
                addresses.extend_from_slice(&to.octets());
                TCP_OVER_IPV4
            }
            (IpAddr::V6(from), IpAddr::V6(to)) => {
                addresses.extend_from_slice(&from.octets());
                addresses.extend_from_slice(&to.octets());
                TCP_OVER_IPV6
            }
            _ => panic!("one family"),
        };
        addresses.extend_from_slice(&source.port().to_be_bytes());
        addresses.extend_from_slice(&destination.port().to_be_bytes());
        let value = fields.len() + SIGNATURE_LEN;
        let mut out = PROXY_V2_SIGNATURE.to_vec();
        out.extend_from_slice(&[VERSION_PROXY, family]);
        out.extend_from_slice(&((addresses.len() + 3 + value) as u16).to_be_bytes());
        out.extend_from_slice(&addresses);
        out.push(HELLO_TLV);
        out.extend_from_slice(&(value as u16).to_be_bytes());
        out.extend_from_slice(&fields);
        let signature = key_pair().sign(&out);
        out.extend_from_slice(signature.as_ref());
        out
    }
}

async fn check(preamble: &[u8]) -> Result<ConnectionHello, HelloError> {
    orders()
        .verify(preamble, address(VANGUARD), address(REPLICA))
        .await
}

#[tokio::test]
async fn the_worked_example_is_accepted() {
    let preamble = unhex(WORKED_EXAMPLE_HEX);
    assert_eq!(preamble, Hello::default().encode(), "both encoders agree");
    let hello = check(&preamble).await.unwrap();
    assert_eq!(hello.service(), "orders");
    assert_eq!(hello.version(), "1.8.0");
    assert_eq!(hello.replica_id(), "orders-7f9c");
    assert_eq!(hello.key_generation(), 1);
    assert_eq!(hello.signed_at(), UNIX_EPOCH + Duration::from_secs(T));
    assert_eq!(hello.gateway(), address(VANGUARD));
}

#[tokio::test]
async fn ipv6_and_ipv4_mapped_endpoints_are_accepted() {
    let six = Hello {
        source: "[fd00::5]:51234",
        destination: "[fd00::9]:8080",
        ..Hello::default()
    }
    .encode();
    orders()
        .verify(&six, address("[fd00::5]:51234"), address("[fd00::9]:8080"))
        .await
        .unwrap();
    // A dual-stack listener sees IPv4 peers as IPv4-mapped IPv6 addresses.
    orders()
        .verify(
            &Hello::default().encode(),
            address("[::ffff:10.0.0.5]:51234"),
            address("[::ffff:10.0.0.9]:8080"),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn anything_but_a_proxy_v2_header_is_refused() {
    for bytes in [
        &b"GET / HTTP/1.1\r\nHost: x\r\n\r\n"[..],
        b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n",
        b"PROXY TCP4 10.0.0.5 10.0.0.9 51234 8080\r\n",
        &[0u8; 64],
    ] {
        assert_eq!(check(bytes).await.unwrap_err(), HelloError::NotProxyV2);
    }
}

#[tokio::test]
async fn a_malformed_header_is_refused_before_any_key_lookup() {
    let good = Hello::default().encode();
    let mut local = good.clone();
    local[12] = 0x20; // command LOCAL
    assert_eq!(
        check(&local).await.unwrap_err(),
        HelloError::Malformed("not version 2 with the PROXY command")
    );
    let mut udp = good.clone();
    udp[13] = 0x12;
    assert_eq!(
        check(&udp).await.unwrap_err(),
        HelloError::Malformed("not TCP over IPv4 or IPv6")
    );
    let mut other_tlv = good.clone();
    other_tlv[28] = 0x04; // PP2_TYPE_NOOP
    assert_eq!(
        check(&other_tlv).await.unwrap_err(),
        HelloError::Malformed("the first TLV is not the hello")
    );
    // A trailing unsigned TLV.
    let mut trailing = good.clone();
    trailing.extend_from_slice(&[0x04, 0, 0]);
    let length = u16::from_be_bytes([trailing[14], trailing[15]]) + 3;
    trailing[14..16].copy_from_slice(&length.to_be_bytes());
    assert_eq!(
        check(&trailing).await.unwrap_err(),
        HelloError::Malformed("the hello TLV does not end the header")
    );
    let mut format = good.clone();
    format[31] = 2;
    assert_eq!(
        check(&format).await.unwrap_err(),
        HelloError::UnsupportedFormat(2)
    );
    assert_eq!(
        check(&good[..good.len() - 1]).await.unwrap_err(),
        HelloError::Malformed("length")
    );
    let empty_replica = Hello {
        replica: "",
        ..Hello::default()
    }
    .encode();
    assert_eq!(
        check(&empty_replica).await.unwrap_err(),
        HelloError::Malformed("not visible ASCII")
    );
}

#[tokio::test]
async fn any_changed_byte_is_a_bad_signature() {
    let good = Hello::default().encode();
    // The destination port, the time, the service, and the signature itself.
    for index in [27, 36, 47, good.len() - 1] {
        let mut changed = good.clone();
        changed[index] ^= 1;
        assert_eq!(
            check(&changed).await.unwrap_err(),
            HelloError::BadSignature,
            "byte {index}"
        );
    }
}

#[tokio::test]
async fn an_unknown_generation_is_refused_when_admin_cannot_supply_it() {
    let other = Hello {
        generation: 2,
        ..Hello::default()
    }
    .encode();
    assert_eq!(check(&other).await.unwrap_err(), HelloError::UnknownKey(2));
}

#[tokio::test]
async fn the_signing_time_must_be_within_30_seconds_either_way() {
    let hello = Hello::default().encode();
    for accepted in [T - 30, T, T + 30] {
        at(accepted);
        check(&hello).await.unwrap();
    }
    for refused in [T - 31, T + 31] {
        at(refused);
        assert_eq!(
            check(&hello).await.unwrap_err(),
            HelloError::OutsideWindow {
                signed_at: T,
                now: refused
            }
        );
    }
}

#[tokio::test]
async fn another_service_version_or_replica_is_refused() {
    for (service, replica, error) in [
        (
            "orders@1.9.0",
            "orders-7f9c",
            HelloError::WrongService {
                signed: "orders@1.9.0".into(),
                expected: "orders@1.8.0".into(),
            },
        ),
        (
            "billing@1.8.0",
            "orders-7f9c",
            HelloError::WrongService {
                signed: "billing@1.8.0".into(),
                expected: "orders@1.8.0".into(),
            },
        ),
        (
            "orders@1.8.0",
            "orders-0000",
            HelloError::WrongReplica {
                signed: "orders-0000".into(),
                expected: "orders-7f9c".into(),
            },
        ),
    ] {
        let hello = Hello {
            service,
            replica,
            ..Hello::default()
        }
        .encode();
        assert_eq!(check(&hello).await.unwrap_err(), error);
    }
}

#[tokio::test]
async fn the_hello_must_name_the_connections_own_endpoints() {
    let hello = Hello::default().encode();
    let verifier = orders();
    assert_eq!(
        verifier
            .verify(&hello, address("10.0.0.6:51234"), address(REPLICA))
            .await
            .unwrap_err(),
        HelloError::SourceMismatch {
            signed: address(VANGUARD),
            peer: address("10.0.0.6:51234"),
        }
    );
    assert!(matches!(
        verifier
            .verify(&hello, address("10.0.0.5:51235"), address(REPLICA))
            .await,
        Err(HelloError::SourceMismatch { .. })
    ));
    assert_eq!(
        verifier
            .verify(&hello, address(VANGUARD), address("10.0.0.9:8081"))
            .await
            .unwrap_err(),
        HelloError::DestinationMismatch {
            signed: address(REPLICA),
            local: address("10.0.0.9:8081"),
        }
    );
}

#[tokio::test]
async fn a_second_registration_of_the_same_replica_is_accepted_too() {
    let admin = AdminClient::new("http://127.0.0.1:9", "orders-7f9c").unwrap();
    let verifier = orders()
        .with_registration(&registration("identity", "2.3.0", "orders-7f9c"))
        .unwrap();
    let identity = Hello {
        service: "identity@2.3.0",
        ..Hello::default()
    }
    .encode();
    let hello = verifier
        .verify(&identity, address(VANGUARD), address(REPLICA))
        .await
        .unwrap();
    assert_eq!((hello.service(), hello.version()), ("identity", "2.3.0"));
    let other = Hello {
        service: "billing@1.0.0",
        ..Hello::default()
    }
    .encode();
    assert_eq!(
        verifier
            .verify(&other, address(VANGUARD), address(REPLICA))
            .await
            .unwrap_err(),
        HelloError::WrongService {
            signed: "billing@1.0.0".into(),
            expected: "orders@1.8.0, identity@2.3.0".into(),
        }
    );
    // Another instance's registration cannot be added.
    let _ = admin;
    assert!(matches!(
        orders().with_registration(&registration("identity", "2.3.0", "other-1")),
        Err(Error::InvalidReplicaId(_))
    ));
}

mod reading {
    use super::*;
    use tokio::io::AsyncWriteExt;

    async fn accept_bytes(
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<ConnectionHello, HelloError> {
        let (mut client, mut server) = tokio::io::duplex(4096);
        tokio::spawn(async move {
            client.write_all(&bytes).await.unwrap();
            // Keep the connection open until the server is done.
            tokio::time::sleep(Duration::from_secs(5)).await;
            drop(client);
        });
        orders()
            .with_timeout(timeout)
            .accept(&mut server, address(VANGUARD), address(REPLICA))
            .await
    }

    #[tokio::test]
    async fn exactly_the_hello_is_read_and_the_request_follows() {
        let mut bytes = Hello::default().encode();
        bytes.extend_from_slice(b"GET / HTTP/1.1\r\n");
        let (mut client, mut server) = tokio::io::duplex(4096);
        client.write_all(&bytes).await.unwrap();
        orders()
            .accept(&mut server, address(VANGUARD), address(REPLICA))
            .await
            .unwrap();
        let mut rest = [0; 16];
        server.read_exact(&mut rest).await.unwrap();
        assert_eq!(&rest, b"GET / HTTP/1.1\r\n");
    }

    #[tokio::test]
    async fn an_oversized_hello_is_refused_without_reading_it() {
        let mut header = Hello::default().encode()[..16].to_vec();
        header[14..16].copy_from_slice(&2000u16.to_be_bytes());
        assert_eq!(
            accept_bytes(header, Duration::from_secs(1))
                .await
                .unwrap_err(),
            HelloError::Oversized(2016)
        );
    }

    #[tokio::test]
    async fn a_slow_hello_times_out() {
        // Half a header, then nothing.
        let half = Hello::default().encode()[..8].to_vec();
        assert_eq!(
            accept_bytes(half, Duration::from_millis(100))
                .await
                .unwrap_err(),
            HelloError::Timeout(Duration::from_millis(100))
        );
    }

    #[tokio::test]
    async fn a_connection_that_closes_early_is_refused() {
        let (client, mut server) = tokio::io::duplex(64);
        drop(client);
        assert_eq!(
            orders()
                .accept(&mut server, address(VANGUARD), address(REPLICA))
                .await
                .unwrap_err(),
            HelloError::Closed
        );
        let hello = Hello::default().encode();
        let (mut client, mut server) = tokio::io::duplex(4096);
        client.write_all(&hello[..40]).await.unwrap();
        drop(client);
        assert_eq!(
            orders()
                .accept(&mut server, address(VANGUARD), address(REPLICA))
                .await
                .unwrap_err(),
            HelloError::Closed
        );
    }
}

#[test]
fn a_refusal_is_the_pinned_bytes_with_the_check_that_failed() {
    // The shared test vector: `vanguard-proxy` and the TypeScript SDK pin these bytes too.
    let refusal = HelloError::WrongService {
        signed: "orders@1.9.0".into(),
        expected: "orders@1.8.0".into(),
    }
    .refusal()
    .unwrap();
    assert_eq!(refusal.to_vec(), unhex("0d0a0d0a000d0a5245465553450a0109"));
    let codes = [
        (HelloError::Io(io::ErrorKind::ConnectionReset), 0),
        (HelloError::Timeout(Duration::from_secs(3)), 1),
        (HelloError::NotProxyV2, 2),
        (HelloError::Oversized(2000), 3),
        (HelloError::Malformed("length"), 4),
        (HelloError::UnsupportedFormat(2), 5),
        (HelloError::UnknownKey(9), 6),
        (HelloError::BadSignature, 7),
        (
            HelloError::OutsideWindow {
                signed_at: 0,
                now: 60,
            },
            8,
        ),
        (
            HelloError::WrongReplica {
                signed: "a".into(),
                expected: "b".into(),
            },
            10,
        ),
        (
            HelloError::SourceMismatch {
                signed: address("10.0.0.1:1"),
                peer: address("10.0.0.1:2"),
            },
            11,
        ),
        (
            HelloError::DestinationMismatch {
                signed: address("10.0.0.1:1"),
                local: address("10.0.0.1:2"),
            },
            12,
        ),
        (HelloError::Overloaded, 13),
    ];
    for (error, code) in codes {
        let refusal = error.refusal().unwrap();
        assert_eq!(refusal[..15], *b"\r\n\r\n\0\r\nREFUSE\n\x01", "{error}");
        assert_eq!(refusal[15], code, "{error}");
    }
    // A peer that closed reads nothing more.
    assert_eq!(HelloError::Closed.refusal(), None);
}
