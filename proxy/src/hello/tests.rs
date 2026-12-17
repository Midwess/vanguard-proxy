use super::*;
use crate::fixtures::{SIGNING_PUBLIC_KEY, SIGNING_SEED, pkcs8_v2, signing_key_row};
use ring::signature::{ED25519, UnparsedPublicKey};
use vanguard_postgres::models::signing_keys;

fn key() -> SigningKey {
    SigningKey::from_row(&signing_key_row()).expect("the fixture key is usable")
}

const SIGNED_AT: u64 = 1_765_843_200;

fn orders() -> HelloTarget<'static> {
    HelloTarget {
        service: "orders@1.8.0",
        replica: "orders-7f9c",
    }
}

fn encoded(source: &str, destination: &str) -> Vec<u8> {
    let mut out = Vec::new();
    encode(
        &key(),
        orders(),
        source.parse().unwrap(),
        destination.parse().unwrap(),
        SIGNED_AT,
        &mut out,
    );
    out
}

#[test]
fn an_ipv4_hello_is_a_proxy_v2_header_with_one_signed_tlv() {
    let hello = encoded("10.0.0.5:51234", "10.0.0.9:8080");
    // The PROXY v2 signature, version 2 + PROXY, TCP over IPv4.
    assert_eq!(&hello[..12], b"\r\n\r\n\0\r\nQUIT\n");
    assert_eq!(hello[12], 0x21);
    assert_eq!(hello[13], 0x11);
    let length = usize::from(u16::from_be_bytes([hello[14], hello[15]]));
    assert_eq!(
        hello.len(),
        16 + length,
        "the length covers everything after it"
    );
    // Source then destination address, then source then destination port.
    assert_eq!(&hello[16..20], &[10, 0, 0, 5]);
    assert_eq!(&hello[20..24], &[10, 0, 0, 9]);
    assert_eq!(&hello[24..26], &51234u16.to_be_bytes());
    assert_eq!(&hello[26..28], &8080u16.to_be_bytes());
    // One TLV, 0xE0, running to the end.
    assert_eq!(hello[28], HELLO_TLV);
    let value_length = usize::from(u16::from_be_bytes([hello[29], hello[30]]));
    assert_eq!(31 + value_length, hello.len());
    let value = &hello[31..];
    assert_eq!(value[0], HELLO_FORMAT);
    assert_eq!(&value[1..5], &1u32.to_be_bytes(), "key generation");
    assert_eq!(&value[5..13], &SIGNED_AT.to_be_bytes());
    assert_eq!(&value[13..15], &12u16.to_be_bytes());
    assert_eq!(&value[15..27], b"orders@1.8.0");
    assert_eq!(&value[27..29], &11u16.to_be_bytes());
    assert_eq!(&value[29..40], b"orders-7f9c");
    assert_eq!(value.len(), 40 + 64);
}

#[test]
fn the_signature_covers_every_byte_before_it() {
    let hello = encoded("10.0.0.5:51234", "10.0.0.9:8080");
    let (signed, signature) = hello.split_at(hello.len() - SIGNATURE_LEN);
    UnparsedPublicKey::new(&ED25519, SIGNING_PUBLIC_KEY)
        .verify(signed, signature)
        .expect("signed with the fixture key");
    // Any changed byte breaks it: here the destination port.
    let mut moved = signed.to_vec();
    moved[27] ^= 1;
    assert!(
        UnparsedPublicKey::new(&ED25519, SIGNING_PUBLIC_KEY)
            .verify(&moved, signature)
            .is_err()
    );
}

#[test]
fn an_ipv6_hello_carries_sixteen_byte_addresses() {
    let hello = encoded("[fd00::5]:51234", "[fd00::9]:8080");
    assert_eq!(hello[13], 0x21, "TCP over IPv6");
    assert_eq!(
        hello[16..32],
        "fd00::5".parse::<Ipv6Addr>().unwrap().octets()
    );
    assert_eq!(
        hello[32..48],
        "fd00::9".parse::<Ipv6Addr>().unwrap().octets()
    );
    assert_eq!(&hello[48..50], &51234u16.to_be_bytes());
    assert_eq!(&hello[50..52], &8080u16.to_be_bytes());
    assert_eq!(hello[52], HELLO_TLV);
}

#[test]
fn mixed_families_are_sent_as_ipv6() {
    let hello = encoded("10.0.0.5:51234", "[fd00::9]:8080");
    assert_eq!(hello[13], 0x21);
    assert_eq!(
        hello[16..32],
        "10.0.0.5"
            .parse::<std::net::Ipv4Addr>()
            .unwrap()
            .to_ipv6_mapped()
            .octets()
    );
}

/// Pinned so the SDK's parser and this encoder cannot drift apart unnoticed; the SDK's
/// tests decode the same bytes.
#[test]
fn the_worked_example_is_stable() {
    let hello = encoded("10.0.0.5:51234", "10.0.0.9:8080");
    let hex: String = hello.iter().map(|byte| format!("{byte:02x}")).collect();
    assert_eq!(hex, WORKED_EXAMPLE_HEX);
}

/// Source `10.0.0.5:51234`, destination `10.0.0.9:8080`, `orders@1.8.0`, `orders-7f9c`,
/// key generation 1 (the RFC 8032 test key), signed at `1765843200`.
pub const WORKED_EXAMPLE_HEX: &str = concat!(
    "0d0a0d0a000d0a515549540a", // PROXY v2 signature
    "21",                       // version 2, PROXY
    "11",                       // TCP over IPv4
    "0077",                     // 119 bytes follow
    "0a000005",                 // source 10.0.0.5
    "0a000009",                 // destination 10.0.0.9
    "c822",                     // source port 51234
    "1f90",                     // destination port 8080
    "e0",                       // the hello TLV
    "0068",                     // 104 bytes of value
    "01",                       // format 1
    "00000001",                 // key generation 1
    "000000006940a100",         // signed at 1765843200
    "000c",
    "6f726465727340312e382e30", // orders@1.8.0
    "000b",
    "6f72646572732d37663963", // orders-7f9c
    "5febe6968a5cd01739374bcfb2f0e852d0c9d791b0b85d05681a406e398fda19",
    "bb60357d1d6abbe37b41db3f6872f9eafed5312e41ac350b7c34e46965df3f00",
);

#[test]
fn unusable_key_rows_are_rejected() {
    let row = signing_key_row();
    let rejected = |row: signing_keys::Model| SigningKey::from_row(&row).unwrap_err();
    assert_eq!(
        rejected(signing_keys::Model {
            algorithm: "rsa".into(),
            ..row.clone()
        }),
        SigningKeyError::UnknownAlgorithm("rsa".into())
    );
    for generation in [0, -1] {
        assert_eq!(
            rejected(signing_keys::Model {
                generation,
                ..row.clone()
            }),
            SigningKeyError::InvalidGeneration(generation)
        );
    }
    // A PKCS#8 v1 document (no public key), as `openssl genpkey` writes, and garbage.
    let mut v1 = vec![
        0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04,
        0x20,
    ];
    v1.extend_from_slice(&SIGNING_SEED);
    for private_key in [v1, vec![1, 2, 3], Vec::new()] {
        assert_eq!(
            rejected(signing_keys::Model {
                private_key,
                ..row.clone()
            }),
            SigningKeyError::InvalidPrivateKey
        );
    }
    // A document whose embedded public key is not the seed's is refused by ring itself.
    let mut wrong = SIGNING_PUBLIC_KEY;
    wrong[0] ^= 1;
    assert_eq!(
        rejected(signing_keys::Model {
            private_key: pkcs8_v2(&SIGNING_SEED, &wrong),
            ..row.clone()
        }),
        SigningKeyError::InvalidPrivateKey
    );
    // The stored public column must match the private key.
    assert_eq!(
        rejected(signing_keys::Model {
            public_key: wrong.to_vec(),
            ..row.clone()
        }),
        SigningKeyError::PublicKeyMismatch
    );
    assert_eq!(key().generation(), 1);
}

#[test]
fn the_refusal_is_pinned() {
    // The shared test vector: the Rust and TypeScript SDKs write exactly these bytes when
    // a hello names another service version (reason 9).
    assert_eq!(
        testing::refusal(9),
        [
            0x0d, 0x0a, 0x0d, 0x0a, 0x00, 0x0d, 0x0a, 0x52, 0x45, 0x46, 0x55, 0x53, 0x45, 0x0a,
            0x01, 0x09,
        ]
    );
    assert_eq!(refusal_reason(9), "wrong_service");
    assert_eq!(refusal_reason(13), "overloaded");
    assert_eq!(refusal_reason(200), "unknown");
}

#[test]
fn a_refusal_cannot_be_read_as_a_response() {
    let refusal = testing::refusal(1);
    assert!(!refusal.starts_with(b"HTTP/"));
    // An HTTP/2 frame header: 24-bit length, then the type.
    let length = u32::from_be_bytes([0, refusal[0], refusal[1], refusal[2]]);
    assert!(length > 16_384, "over the smallest maximum frame size");
    assert_ne!(refusal[3], 0x04, "not SETTINGS");
    // A TLS record's content type.
    assert!(!(20..=24).contains(&refusal[0]));
}
