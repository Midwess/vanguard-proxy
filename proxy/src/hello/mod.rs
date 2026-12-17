//! The connection hello: the first bytes of every upstream connection Vanguard opens, a
//! signed PROXY protocol v2 preamble that proves the connection comes from Vanguard and
//! names the service version and replica it is meant for.
//!
//! The preamble is a standard PROXY protocol v2 header
//! (<https://www.haproxy.org/download/2.9/doc/proxy-protocol.txt>), command `PROXY`, TCP.
//! Its address block holds the connection's own endpoints: Vanguard's local address and
//! port as the source, the replica address it dialed as the destination. It carries
//! exactly one TLV, type [`HELLO_TLV`] (`0xE0`, in the range the specification leaves to
//! applications), whose value is, all integers big-endian:
//!
//! ```text
//! format      u8    1
//! key         u32   signing key generation
//! signed at   u64   unix seconds
//! service     u16 length, then `name@version` (the `s` the replica checks)
//! replica     u16 length, then the replica ID (`r`)
//! signature   64    ed25519 over every preamble byte before it
//! ```
//!
//! The signature covers the fixed header (with its length), the address block and the TLV
//! fields, so none can change without breaking it. Vanguard signs once per connection; the
//! requests sent on it carry no signature. The replica checks the preamble before reading
//! any HTTP (`vanguard_sdk::hello`). For an `https` or `grpcs` replica the preamble comes
//! before the TLS ClientHello, the way a PROXY protocol listener expects it.
//!
//! A replica that refuses a hello says so before it closes the connection: it writes the
//! 16-byte refusal, [`REFUSAL_PREFIX`] and a reason code, and nothing else. Vanguard
//! retries a request on another replica, and counts the refusal against the replica's
//! health, only when the first bytes a new connection receives are a refusal. A connection
//! that closes or resets silently, or breaks off a response, is an ordinary upstream
//! failure: the replica may have read and acted on the request, so it is never resent.
//!
//! ```text
//! signature   14    \r\n\r\n\0\r\nREFUSE\n   (0D 0A 0D 0A 00 0D 0A 52 45 46 55 53 45 0A)
//! format      u8    1
//! reason      u8    see `refusal_reason`
//! ```
//!
//! No HTTP/1.1 response, HTTP/2 frame or TLS record starts this way: a response starts with
//! `HTTP/`, a TLS record with a content type from 20 to 24, and the server's first HTTP/2
//! frame is a `SETTINGS` frame (type 4) whose 24-bit length is a multiple of 6, while this
//! would read as a frame of type `0x0A` and length 854,541, over every peer's maximum.

#[cfg(test)]
mod sdk_tests;
#[cfg(test)]
pub(crate) mod testing;
#[cfg(test)]
mod tests;

use ring::signature::{Ed25519KeyPair, KeyPair};
use std::{
    fmt,
    net::{IpAddr, Ipv6Addr, SocketAddr},
};
use vanguard_postgres::models::signing_keys;

/// The twelve bytes every PROXY protocol v2 header starts with.
pub const PROXY_V2_SIGNATURE: [u8; 12] = *b"\r\n\r\n\0\r\nQUIT\n";
/// Version 2, command `PROXY`.
const VERSION_PROXY: u8 = 0x21;
const TCP_OVER_IPV4: u8 = 0x11;
const TCP_OVER_IPV6: u8 = 0x21;
/// The hello's TLV type, from the range PROXY protocol v2 reserves for applications.
pub const HELLO_TLV: u8 = 0xE0;
/// The layout of the TLV value described in the module documentation.
pub const HELLO_FORMAT: u8 = 1;
/// An ed25519 signature.
pub const SIGNATURE_LEN: usize = 64;

/// A refusal's first fifteen bytes: its signature and format. The sixteenth is the reason.
pub const REFUSAL_PREFIX: [u8; 15] = *b"\r\n\r\n\0\r\nREFUSE\n\x01";
/// The whole refusal.
pub const REFUSAL_LEN: usize = 16;

/// The name of a refusal's reason code, for logs. Codes follow the SDK's checks in order;
/// an unknown code is a newer SDK's reason.
pub fn refusal_reason(code: u8) -> &'static str {
    match code {
        0 => "io",
        1 => "timeout",
        2 => "not_proxy_v2",
        3 => "oversized",
        4 => "malformed",
        5 => "unsupported_format",
        6 => "unknown_key",
        7 => "bad_signature",
        8 => "outside_window",
        9 => "wrong_service",
        10 => "wrong_replica",
        11 => "source_mismatch",
        12 => "destination_mismatch",
        13 => "overloaded",
        _ => "unknown",
    }
}

/// The only algorithm `signing_keys` allows.
const ED25519: &str = "ed25519";

/// The gateway's active ed25519 key, from `signing_keys`, compiled with the snapshot.
/// Its `Debug` shows the generation and the public key only.
pub struct SigningKey {
    generation: u32,
    key_pair: Ed25519KeyPair,
}

/// Why a `signing_keys` row cannot sign.
#[derive(Debug, PartialEq, Eq)]
pub enum SigningKeyError {
    UnknownAlgorithm(String),
    InvalidGeneration(i32),
    /// Not a PKCS#8 v2 ed25519 document.
    InvalidPrivateKey,
    /// `public_key` is not the private key's public half.
    PublicKeyMismatch,
}

impl fmt::Display for SigningKeyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SigningKeyError::UnknownAlgorithm(algorithm) => {
                write!(f, "unknown signing algorithm {algorithm:?}")
            }
            SigningKeyError::InvalidGeneration(generation) => {
                write!(f, "invalid key generation {generation}")
            }
            SigningKeyError::InvalidPrivateKey => {
                f.write_str("the private key is not a PKCS#8 v2 ed25519 document")
            }
            SigningKeyError::PublicKeyMismatch => {
                f.write_str("the public key does not match the private key")
            }
        }
    }
}

impl SigningKey {
    pub fn from_row(row: &signing_keys::Model) -> Result<Self, SigningKeyError> {
        if row.algorithm != ED25519 {
            return Err(SigningKeyError::UnknownAlgorithm(row.algorithm.clone()));
        }
        let generation = u32::try_from(row.generation)
            .ok()
            .filter(|generation| *generation >= 1)
            .ok_or(SigningKeyError::InvalidGeneration(row.generation))?;
        // `from_pkcs8` accepts only v2 documents, which carry the public key, and checks
        // that both halves agree.
        let key_pair = Ed25519KeyPair::from_pkcs8(&row.private_key)
            .map_err(|_| SigningKeyError::InvalidPrivateKey)?;
        if key_pair.public_key().as_ref() != row.public_key.as_slice() {
            return Err(SigningKeyError::PublicKeyMismatch);
        }
        Ok(Self {
            generation,
            key_pair,
        })
    }

    pub fn generation(&self) -> u32 {
        self.generation
    }
}

impl fmt::Debug for SigningKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SigningKey")
            .field("generation", &self.generation)
            .field("public_key", self.key_pair.public_key())
            .finish()
    }
}

/// Who a new connection is for: the hello's `s` and `r`. Pooled connections are reused
/// only for requests to the same target.
#[derive(Clone, Copy, Debug)]
pub struct HelloTarget<'a> {
    /// `name@version` of the version the request is routed under.
    pub service: &'a str,
    /// The replica's ID.
    pub replica: &'a str,
}

/// Writes the signed hello for a connection from `source` to `destination` into `out`,
/// replacing its contents. Both addresses are sent as IPv4 when both are IPv4, otherwise
/// as IPv6 (IPv4 addresses mapped).
pub fn encode(
    key: &SigningKey,
    target: HelloTarget<'_>,
    source: SocketAddr,
    destination: SocketAddr,
    signed_at: u64,
    out: &mut Vec<u8>,
) {
    let service = target.service.as_bytes();
    let replica = target.replica.as_bytes();
    // Admin limits names, versions and replica IDs to 128 bytes each, so every length
    // fits in a `u16`.
    let length = |length: usize| u16::try_from(length).expect("admin bounds the fields");
    let (family, addresses) = match (source.ip(), destination.ip()) {
        (IpAddr::V4(_), IpAddr::V4(_)) => (TCP_OVER_IPV4, 4 + 4 + 2 + 2),
        _ => (TCP_OVER_IPV6, 16 + 16 + 2 + 2),
    };
    let value = 1 + 4 + 8 + 2 + service.len() + 2 + replica.len() + SIGNATURE_LEN;
    let after_header = addresses + 3 + value;
    out.clear();
    out.reserve(16 + after_header);
    out.extend_from_slice(&PROXY_V2_SIGNATURE);
    out.push(VERSION_PROXY);
    out.push(family);
    out.extend_from_slice(&length(after_header).to_be_bytes());
    match (source.ip(), destination.ip()) {
        (IpAddr::V4(from), IpAddr::V4(to)) => {
            out.extend_from_slice(&from.octets());
            out.extend_from_slice(&to.octets());
        }
        (from, to) => {
            out.extend_from_slice(&ipv6(from).octets());
            out.extend_from_slice(&ipv6(to).octets());
        }
    }
    out.extend_from_slice(&source.port().to_be_bytes());
    out.extend_from_slice(&destination.port().to_be_bytes());
    out.push(HELLO_TLV);
    out.extend_from_slice(&length(value).to_be_bytes());
    out.push(HELLO_FORMAT);
    out.extend_from_slice(&key.generation.to_be_bytes());
    out.extend_from_slice(&signed_at.to_be_bytes());
    out.extend_from_slice(&length(service.len()).to_be_bytes());
    out.extend_from_slice(service);
    out.extend_from_slice(&length(replica.len()).to_be_bytes());
    out.extend_from_slice(replica);
    let signature = key.key_pair.sign(out);
    out.extend_from_slice(signature.as_ref());
    debug_assert_eq!(out.len(), 16 + after_header);
}

fn ipv6(ip: IpAddr) -> Ipv6Addr {
    match ip {
        IpAddr::V4(ip) => ip.to_ipv6_mapped(),
        IpAddr::V6(ip) => ip,
    }
}
