//! Checks gateway signatures in tests the way a service does: parse the header, rebuild
//! the signed text from what the replica received, and verify it with the RFC 8032 test
//! key every test snapshot signs with.

use crate::fixtures::SIGNING_PUBLIC_KEY;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hyper::Uri;
use ring::signature::{ED25519, UnparsedPublicKey};
use serde_json::Value;

/// A verified signature's fields before `sig`, in header order.
#[derive(Debug)]
pub struct Signed {
    pub fields: Vec<(String, String)>,
}

impl Signed {
    /// The value of `key`, such as `s` or `rt`.
    pub fn get(&self, key: &str) -> Option<&str> {
        self.fields
            .iter()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value.as_str())
    }

    /// Every key, in header order.
    pub fn keys(&self) -> Vec<&str> {
        self.fields.iter().map(|(name, _)| name.as_str()).collect()
    }

    /// `h`'s names; empty when `h` is absent.
    pub fn signed_headers(&self) -> Vec<&str> {
        self.get("h")
            .map(|names| names.split(',').collect())
            .unwrap_or_default()
    }
}

/// Verifies `value` over the request lines and the values of the headers `h` names, which
/// `header_values` returns in the order the replica received them. Panics with the reason
/// when the signature does not verify.
pub fn verify(
    value: &str,
    method: &str,
    authority: &str,
    path_and_query: &str,
    header_values: impl Fn(&str) -> Vec<Vec<u8>>,
    body: Option<&[u8]>,
) -> Signed {
    let (prefix, signature) = value
        .split_once(";sig=")
        .unwrap_or_else(|| panic!("no signature in {value}"));
    let mut parts = prefix.split(';');
    assert_eq!(parts.next(), Some("v2"), "{value}");
    let fields: Vec<(String, String)> = parts
        .map(|field| {
            let (key, value) = field.split_once('=').expect("key=value");
            (key.to_owned(), value.to_owned())
        })
        .collect();
    let signed = Signed { fields };
    let mut text = Vec::new();
    text.extend_from_slice(prefix.as_bytes());
    for line in [method, authority, path_and_query] {
        text.push(b'\n');
        text.extend_from_slice(line.as_bytes());
    }
    for name in signed.signed_headers() {
        for header in header_values(name) {
            text.push(b'\n');
            text.extend_from_slice(name.as_bytes());
            text.push(b':');
            text.extend_from_slice(&header);
        }
    }
    if let Some(body) = body {
        text.push(b'\n');
        let digest = ring::digest::digest(&ring::digest::SHA256, body);
        for byte in digest.as_ref() {
            text.extend_from_slice(format!("{byte:02x}").as_bytes());
        }
    }
    let signature = URL_SAFE_NO_PAD.decode(signature).expect("base64url");
    UnparsedPublicKey::new(&ED25519, SIGNING_PUBLIC_KEY)
        .verify(&text, &signature)
        .unwrap_or_else(|_| {
            panic!(
                "the signature does not verify over:\n{}",
                String::from_utf8_lossy(&text)
            )
        });
    signed
}

/// Verifies the one signature a request carried, from `upstream::testing`'s description of
/// it. The authority is `Host` on HTTP/1.1 and the URI's on HTTP/2.
pub fn verify_described(description: &Value) -> Signed {
    let lines = &description["header_lines"];
    let values = lines["vanguard-signature"]
        .as_array()
        .unwrap_or_else(|| panic!("no signature reached the replica: {description}"));
    assert_eq!(values.len(), 1, "exactly one signature: {description}");
    let uri: Uri = description["uri"].as_str().unwrap().parse().unwrap();
    let authority = match uri.authority() {
        Some(authority) => authority.as_str().to_owned(),
        None => lines["host"][0].as_str().unwrap().to_owned(),
    };
    let path = uri.path_and_query().map_or("/", |path| path.as_str());
    verify(
        values[0].as_str().unwrap(),
        description["method"].as_str().unwrap(),
        &authority,
        path,
        |name| {
            lines[name]
                .as_array()
                .map(|values| {
                    values
                        .iter()
                        .map(|value| value.as_str().unwrap().as_bytes().to_vec())
                        .collect()
                })
                .unwrap_or_default()
        },
        None,
    )
}
