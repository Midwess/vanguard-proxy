//! The gateway signature: one `Vanguard-Signature` header on every request Vanguard sends
//! to a service, each upstream forward and each middleware callback.
//!
//! The header value is `;`-separated fields in a fixed order, then the ed25519 signature:
//!
//! ```text
//! v2;k=<generation>;t=<unix seconds>;i=<request ID>;a=<hop>;s=<service>@<version>;
//!   r=<replica ID>;(rt=<route>|m=<middleware>);l=<listener>;c=<client IP>[;h=<names>];sig=<base64url>
//! ```
//!
//! The signed text is that value up to `;sig=`, then, one per line (`\n`, no trailing
//! newline): the method, the authority and the path with query as the replica receives
//! them, one `name:value` line per value of each header named in `h`, and on callbacks the
//! lowercase hex SHA-256 of the body. Signing is the last change to a request head before
//! it is sent: [`PendingSignature::apply`] replaces any value a plugin wrote, and nothing
//! changes the head after it.

#[cfg(test)]
mod pipeline_tests;
#[cfg(test)]
mod sdk_tests;
#[cfg(test)]
pub(crate) mod testing;
#[cfg(test)]
mod tests;

use crate::{pipeline::exchange::RequestId, routing::Listener};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hyper::{
    HeaderMap, Method,
    body::Bytes,
    header::{HOST, HeaderName, HeaderValue, InvalidHeaderValue},
    http::request,
};
use ring::signature::{Ed25519KeyPair, KeyPair};
use std::{
    cell::RefCell,
    fmt,
    io::Write,
    net::IpAddr,
    time::{SystemTime, UNIX_EPOCH},
};
use vanguard_postgres::models::signing_keys;

/// The header every forward and callback carries. A client's own is removed at ingress.
pub const SIGNATURE_HEADER: HeaderName = HeaderName::from_static("vanguard-signature");

/// The only algorithm `signing_keys` allows.
const ED25519: &str = "ed25519";
/// `;sig=` and 86 base64url characters of a 64-byte ed25519 signature.
const SIGNATURE_SUFFIX: usize = 5 + 86;
/// The scratch buffer keeps at most this much capacity between signatures.
const MAX_RETAINED_SCRATCH: usize = 16 * 1024;

thread_local! {
    /// Each worker builds the signed text here; only the header value is allocated.
    static SIGNED_TEXT: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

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

    /// Signs one hop and returns the header value. The signed text is built in the worker's
    /// reused scratch buffer, so once it has grown the header value is the only allocation. Fails only when a field holds
    /// a byte a header value cannot, which admin's validation of names and IDs rules out.
    pub fn sign(
        &self,
        fields: &SignatureFields<'_>,
        request: &SignedRequest<'_>,
    ) -> Result<HeaderValue, InvalidHeaderValue> {
        SIGNED_TEXT.with_borrow_mut(|text| {
            text.clear();
            let prefix = signed_text(self.generation, fields, request, text);
            let signature = self.key_pair.sign(text);
            let mut value = Vec::with_capacity(prefix + SIGNATURE_SUFFIX);
            value.extend_from_slice(&text[..prefix]);
            value.extend_from_slice(b";sig=");
            let start = value.len();
            value.resize(start + SIGNATURE_SUFFIX - 5, 0);
            let written = URL_SAFE_NO_PAD
                .encode_slice(signature.as_ref(), &mut value[start..])
                .expect("86 characters hold a 64-byte signature");
            debug_assert_eq!(written, SIGNATURE_SUFFIX - 5);
            if text.capacity() > MAX_RETAINED_SCRATCH {
                *text = Vec::new();
            }
            // Exactly as long as its capacity, so `Bytes` keeps the allocation as is.
            HeaderValue::from_maybe_shared(Bytes::from(value))
        })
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

/// Fields that come from the client's request. Only `hop` changes between hops.
#[derive(Clone, Copy, Debug)]
pub struct HopOrigin {
    /// `i`: the request's ID, logged as `request_id`.
    pub request_id: RequestId,
    /// `a`: the hop number within the request, from 0.
    pub hop: u16,
    /// `l`: the listener the client used.
    pub listener: Listener,
    /// `c`: the resolved client IP (`crate::client_ip`).
    pub client_ip: IpAddr,
}

/// What the hop calls: exactly one of `rt` and `m`.
#[derive(Clone, Copy, Debug)]
pub enum HopTarget<'a> {
    Route(&'a str),
    Middleware(&'a str),
}

/// Every header field before `sig`, in the fixed order. `v2` is constant and `k` comes
/// from the signing key.
pub struct SignatureFields<'a> {
    /// `t`: unix seconds.
    pub signed_at: u64,
    /// `i`, `a`, `l` and `c`.
    pub origin: HopOrigin,
    /// `s`: `name@version`, compiled with the snapshot.
    pub service: &'a str,
    /// `r`: the target replica's ID.
    pub replica: &'a str,
    /// `rt` or `m`.
    pub target: HopTarget<'a>,
    /// `h`: header names middleware set, lowercase, in first-set order. Empty on callbacks.
    pub middleware_headers: &'a [HeaderName],
}

/// What the replica receives, read from the final request head.
pub struct SignedRequest<'a> {
    pub method: &'a Method,
    /// The `Host` value on HTTP/1.1, `:authority` on HTTP/2.
    pub authority: &'a [u8],
    /// The request target.
    pub path_and_query: &'a str,
    pub headers: &'a HeaderMap,
    /// SHA-256 of the body, on callbacks only.
    pub body_sha256: Option<&'a [u8; 32]>,
}

/// Writes the signed text into `out` and returns the length of its first line, the header
/// value before `;sig=`.
pub fn signed_text(
    key_generation: u32,
    fields: &SignatureFields<'_>,
    request: &SignedRequest<'_>,
    out: &mut Vec<u8>,
) -> usize {
    let origin = &fields.origin;
    // Writing into a `Vec` never fails.
    let _ = write!(
        out,
        "v2;k={key_generation};t={};i={};a={};s={};r={};",
        fields.signed_at, origin.request_id, origin.hop, fields.service, fields.replica
    );
    let _ = match fields.target {
        HopTarget::Route(route) => write!(out, "rt={route}"),
        HopTarget::Middleware(middleware) => write!(out, "m={middleware}"),
    };
    let _ = write!(
        out,
        ";l={};c={}",
        origin.listener.as_str(),
        origin.client_ip
    );
    for (index, name) in fields.middleware_headers.iter().enumerate() {
        out.extend_from_slice(if index == 0 { b";h=" } else { b"," });
        out.extend_from_slice(name.as_str().as_bytes());
    }
    let prefix = out.len();
    for line in [
        request.method.as_str().as_bytes(),
        request.authority,
        request.path_and_query.as_bytes(),
    ] {
        out.push(b'\n');
        out.extend_from_slice(line);
    }
    for name in fields.middleware_headers {
        for value in request.headers.get_all(name) {
            out.push(b'\n');
            out.extend_from_slice(name.as_str().as_bytes());
            out.push(b':');
            out.extend_from_slice(value.as_bytes());
        }
    }
    if let Some(digest) = request.body_sha256 {
        out.push(b'\n');
        for byte in digest {
            out.extend_from_slice(&HEX[usize::from(*byte)]);
        }
    }
    prefix
}

/// Lowercase hex for every byte value.
const HEX: [[u8; 2]; 256] = {
    let digits = b"0123456789abcdef";
    let mut table = [[0; 2]; 256];
    let mut byte = 0;
    while byte < 256 {
        table[byte] = [digits[byte >> 4], digits[byte & 15]];
        byte += 1;
    }
    table
};

/// A signature to make once a connection to the replica is ready: everything but `t` and
/// the request lines, which come from the final head.
pub struct PendingSignature<'a> {
    pub key: &'a SigningKey,
    pub origin: HopOrigin,
    pub service: &'a str,
    pub replica: &'a str,
    pub target: HopTarget<'a>,
    pub middleware_headers: &'a [HeaderName],
}

impl PendingSignature<'_> {
    /// Signs the head as it will be sent: the method, the authority (the URI's, else
    /// `Host`), the path and query, and the headers. `t` is the system clock now. Inserts
    /// the header, replacing every value a plugin wrote. Call it last: nothing may change
    /// the head after it.
    pub fn apply(
        self,
        parts: &mut request::Parts,
        body_sha256: Option<&[u8; 32]>,
    ) -> Result<(), InvalidHeaderValue> {
        let signed_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| since.as_secs());
        let authority = match parts.uri.authority() {
            Some(authority) => authority.as_str().as_bytes(),
            None => parts
                .headers
                .get(HOST)
                .map_or(&[][..], HeaderValue::as_bytes),
        };
        let fields = SignatureFields {
            signed_at,
            origin: self.origin,
            service: self.service,
            replica: self.replica,
            target: self.target,
            middleware_headers: self.middleware_headers,
        };
        let request = SignedRequest {
            method: &parts.method,
            authority,
            path_and_query: parts.uri.path_and_query().map_or("/", |path| path.as_str()),
            headers: &parts.headers,
            body_sha256,
        };
        let value = self.key.sign(&fields, &request)?;
        parts.headers.insert(SIGNATURE_HEADER, value);
        Ok(())
    }
}

/// Per-request signing bookkeeping, kept in the request head.
#[derive(Default)]
pub struct RequestSigning {
    next_hop: u16,
    /// Lowercase names in first-set order, without duplicates. Allocates only when
    /// middleware sets a header.
    middleware_headers: Vec<HeaderName>,
}

impl RequestSigning {
    /// Returns the next hop number and advances it, saturating at `u16::MAX`.
    pub fn next_hop(&mut self) -> u16 {
        let hop = self.next_hop;
        self.next_hop = hop.saturating_add(1);
        hop
    }

    /// Records a header name an approval `set`.
    pub fn middleware_set(&mut self, name: &HeaderName) {
        if !self.middleware_headers.contains(name) {
            self.middleware_headers.push(name.clone());
        }
    }

    #[cfg(test)]
    pub fn middleware_headers(&self) -> &[HeaderName] {
        &self.middleware_headers
    }

    /// Moves the names out for the forward, which is the last hop.
    pub fn take_middleware_headers(&mut self) -> Vec<HeaderName> {
        std::mem::take(&mut self.middleware_headers)
    }
}
