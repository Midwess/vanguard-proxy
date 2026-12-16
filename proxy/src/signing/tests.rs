use super::*;
use crate::fixtures::{
    SIGNING_PUBLIC_KEY, SIGNING_PUBLIC_KEY_BASE64, SIGNING_SEED, pkcs8_v2, signing_key_row,
};
use hyper::{Request, header::HeaderValue};
use ring::signature::{ED25519, UnparsedPublicKey};

/// The worked example's forward header (`blueprint.md`), signed at `t=1765843200` with the
/// RFC 8032 test key. Pinned in the SDK's tests too.
pub const FORWARD_VECTOR: &str = "v2;k=1;t=1765843200;i=7f3a9c0e5b2d4f81000000000000002a;a=2;s=orders@1.8.0;r=orders-7f9c;rt=admin;l=proxy_tls;c=203.0.113.7;h=x-user-id;sig=2Au6nfXLcwY08R6b-nUTGMb3s6EmH2wjwkC9XoyMfMisrGPIK0NHRRjGj_ymq7gKG6PEXxZ0of6ZCjSh7UaJBA";
/// The worked example's hop-0 callback to `auth`.
pub const CALLBACK_VECTOR: &str = "v2;k=1;t=1765843200;i=7f3a9c0e5b2d4f81000000000000002a;a=0;s=identity@2.3.0;r=identity-2b1d;m=auth;l=proxy_tls;c=203.0.113.7;sig=privMG57kDcYl7I2VQSRcIf-BR9hOJ1JAftjxl2IeZ2zpQXZ5NUnVBw1pIFtJf7sEbq2KhiSO7c1lnSRZ5dzDA";
/// The 263-byte callback body `named-middleware` serializes for the worked example.
pub const CALLBACK_BODY: &str = r#"{"method":"GET","authority":"api.example.com","path":"/orders/admin/refunds?status=open","headers":{"authorization":["Bearer t0k3n"]},"client_ip":"203.0.113.7","service":"orders","route":"admin","request_id":"7f3a9c0e5b2d4f81000000000000002a","middleware":"auth"}"#;
pub const SIGNED_AT: u64 = 1_765_843_200;

fn key() -> SigningKey {
    SigningKey::from_row(&signing_key_row()).expect("the fixture key is usable")
}

fn origin(hop: u16) -> HopOrigin {
    HopOrigin {
        request_id: RequestId::new(0x7f3a_9c0e_5b2d_4f81, 0x2a),
        hop,
        listener: Listener::ProxyTls,
        client_ip: "203.0.113.7".parse().unwrap(),
    }
}

fn headers(pairs: &[(&str, &[u8])]) -> HeaderMap {
    let mut map = HeaderMap::new();
    for (name, value) in pairs {
        map.append(
            HeaderName::from_bytes(name.as_bytes()).unwrap(),
            HeaderValue::from_bytes(value).unwrap(),
        );
    }
    map
}

fn text(fields: &SignatureFields<'_>, request: &SignedRequest<'_>) -> (String, usize) {
    let mut out = Vec::new();
    let prefix = signed_text(1, fields, request, &mut out);
    (String::from_utf8_lossy(&out).into_owned(), prefix)
}

fn forward_fields(names: &[HeaderName]) -> SignatureFields<'_> {
    SignatureFields {
        signed_at: SIGNED_AT,
        origin: origin(2),
        service: "orders@1.8.0",
        replica: "orders-7f9c",
        target: HopTarget::Route("admin"),
        middleware_headers: names,
    }
}

fn get<'a>(headers: &'a HeaderMap) -> SignedRequest<'a> {
    SignedRequest {
        method: &Method::GET,
        authority: b"10.0.4.12:8080",
        path_and_query: "/orders/admin/refunds?status=open",
        headers,
        body_sha256: None,
    }
}

fn sha256(body: &[u8]) -> [u8; 32] {
    ring::digest::digest(&ring::digest::SHA256, body)
        .as_ref()
        .try_into()
        .unwrap()
}

#[test]
fn fields_come_in_the_fixed_order_and_lines_follow() {
    let names = [HeaderName::from_static("x-user-id")];
    let headers = headers(&[("x-user-id", b"u-42"), ("x-other", b"1")]);
    let (text, prefix) = text(&forward_fields(&names), &get(&headers));
    assert_eq!(
        text,
        "v2;k=1;t=1765843200;i=7f3a9c0e5b2d4f81000000000000002a;a=2;s=orders@1.8.0;r=orders-7f9c;rt=admin;l=proxy_tls;c=203.0.113.7;h=x-user-id\n\
         GET\n10.0.4.12:8080\n/orders/admin/refunds?status=open\nx-user-id:u-42"
    );
    assert_eq!(
        &text[..prefix],
        FORWARD_VECTOR.split(";sig=").next().unwrap()
    );
}

#[test]
fn h_is_omitted_when_middleware_set_nothing() {
    let headers = HeaderMap::new();
    let (text, prefix) = text(&forward_fields(&[]), &get(&headers));
    assert!(
        text[..prefix].ends_with(";l=proxy_tls;c=203.0.113.7"),
        "{text}"
    );
    assert!(!text.contains(";h="));
    assert_eq!(
        &text[prefix..],
        "\nGET\n10.0.4.12:8080\n/orders/admin/refunds?status=open"
    );
}

#[test]
fn a_callback_names_its_middleware_instead_of_a_route() {
    let headers = HeaderMap::new();
    let digest = sha256(CALLBACK_BODY.as_bytes());
    let fields = SignatureFields {
        signed_at: SIGNED_AT,
        origin: origin(0),
        service: "identity@2.3.0",
        replica: "identity-2b1d",
        target: HopTarget::Middleware("auth"),
        middleware_headers: &[],
    };
    let request = SignedRequest {
        method: &Method::POST,
        authority: b"10.0.5.3:8080",
        path_and_query: "/_vanguard/middleware/auth",
        headers: &headers,
        body_sha256: Some(&digest),
    };
    let (text, _) = text(&fields, &request);
    assert_eq!(
        text,
        "v2;k=1;t=1765843200;i=7f3a9c0e5b2d4f81000000000000002a;a=0;s=identity@2.3.0;r=identity-2b1d;m=auth;l=proxy_tls;c=203.0.113.7\n\
         POST\n10.0.5.3:8080\n/_vanguard/middleware/auth\n\
         30580384a300f0df7be592c842d11392c8384b5374f3d845e6c97be07b485168"
    );
    assert!(!text.contains(";rt="));
}

#[test]
fn each_value_of_a_named_header_is_one_line_and_an_absent_name_adds_none() {
    let names = [
        HeaderName::from_static("x-role"),
        HeaderName::from_static("x-gone"),
        HeaderName::from_static("x-user-id"),
    ];
    let headers = headers(&[
        ("x-user-id", b"u-42"),
        ("x-role", b"reader"),
        ("x-role", b"auditor"),
    ]);
    let (text, prefix) = text(&forward_fields(&names), &get(&headers));
    assert!(
        text[..prefix].ends_with(";h=x-role,x-gone,x-user-id"),
        "{text}"
    );
    assert!(
        text.ends_with(
            "/orders/admin/refunds?status=open\nx-role:reader\nx-role:auditor\nx-user-id:u-42"
        ),
        "{text}"
    );
}

#[test]
fn header_values_are_signed_as_bytes() {
    let names = [HeaderName::from_static("x-name")];
    let headers = headers(&[("x-name", b"caf\xe9 \xff")]);
    let mut out = Vec::new();
    signed_text(1, &forward_fields(&names), &get(&headers), &mut out);
    assert!(out.ends_with(b"\nx-name:caf\xe9 \xff"));
}

#[test]
fn the_worked_example_signs_byte_for_byte() {
    let key = key();
    let names = [HeaderName::from_static("x-user-id")];
    let headers = headers(&[("x-user-id", b"u-42")]);
    let forward = key.sign(&forward_fields(&names), &get(&headers)).unwrap();
    assert_eq!(forward, FORWARD_VECTOR);

    let digest = sha256(CALLBACK_BODY.as_bytes());
    assert_eq!(CALLBACK_BODY.len(), 263);
    let callback_headers = HeaderMap::new();
    let callback = key
        .sign(
            &SignatureFields {
                signed_at: SIGNED_AT,
                origin: origin(0),
                service: "identity@2.3.0",
                replica: "identity-2b1d",
                target: HopTarget::Middleware("auth"),
                middleware_headers: &[],
            },
            &SignedRequest {
                method: &Method::POST,
                authority: b"10.0.5.3:8080",
                path_and_query: "/_vanguard/middleware/auth",
                headers: &callback_headers,
                body_sha256: Some(&digest),
            },
        )
        .unwrap();
    assert_eq!(callback, CALLBACK_VECTOR);
}

#[test]
fn a_signature_verifies_with_the_public_key_over_the_signed_text() {
    let key = key();
    let names = [HeaderName::from_static("x-user-id")];
    let headers = headers(&[("x-user-id", b"u-42")]);
    let fields = forward_fields(&names);
    let value = key.sign(&fields, &get(&headers)).unwrap();
    let (_, signature) = value.to_str().unwrap().split_once(";sig=").unwrap();
    let signature = URL_SAFE_NO_PAD.decode(signature).unwrap();
    assert_eq!(signature.len(), 64);
    let mut text = Vec::new();
    signed_text(1, &fields, &get(&headers), &mut text);
    UnparsedPublicKey::new(&ED25519, SIGNING_PUBLIC_KEY)
        .verify(&text, &signature)
        .expect("valid");
    // The scratch buffer is reused; a second signature is identical.
    assert_eq!(key.sign(&fields, &get(&headers)).unwrap(), value);
}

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
fn the_test_key_is_served_as_the_worked_example_shows() {
    assert_eq!(
        URL_SAFE_NO_PAD.encode(SIGNING_PUBLIC_KEY),
        SIGNING_PUBLIC_KEY_BASE64
    );
}

#[test]
fn debug_shows_the_generation_and_public_key_only() {
    let debug = format!("{:?}", key());
    assert!(debug.contains("generation: 1"), "{debug}");
    assert!(debug.contains("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"));
    assert!(!debug.contains("9d61b19d"), "{debug}");
}

#[test]
fn apply_signs_the_final_head_and_replaces_any_earlier_value() {
    let key = key();
    let (mut parts, ()) = Request::get("/orders/7?x=1")
        .header("host", "10.0.4.12:8080")
        .header("vanguard-signature", "planted")
        .header("Vanguard-Signature", "planted too")
        .body(())
        .unwrap()
        .into_parts();
    PendingSignature {
        key: &key,
        origin: origin(0),
        service: "orders@1.8.0",
        replica: "orders-7f9c",
        target: HopTarget::Route("admin"),
        middleware_headers: &[],
    }
    .apply(&mut parts, None)
    .unwrap();
    let values: Vec<_> = parts.headers.get_all(SIGNATURE_HEADER).iter().collect();
    assert_eq!(values.len(), 1);
    let value = values[0].to_str().unwrap();
    let (prefix, _) = value.split_once(";sig=").unwrap();
    let t: u64 = prefix
        .split(';')
        .find_map(|field| field.strip_prefix("t="))
        .unwrap()
        .parse()
        .unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    assert!(now.abs_diff(t) <= 2, "t={t} now={now}");
    let fields = SignatureFields {
        signed_at: t,
        origin: origin(0),
        service: "orders@1.8.0",
        replica: "orders-7f9c",
        target: HopTarget::Route("admin"),
        middleware_headers: &[],
    };
    // The authority comes from `Host` when the URI has none.
    let expected = key
        .sign(
            &fields,
            &SignedRequest {
                method: &Method::GET,
                authority: b"10.0.4.12:8080",
                path_and_query: "/orders/7?x=1",
                headers: &HeaderMap::new(),
                body_sha256: None,
            },
        )
        .unwrap();
    assert_eq!(values[0], expected);

    // HTTP/2: the URI's authority, even with a `Host` header present.
    let (mut parts, ()) = Request::post("http://10.0.5.3:8080/_vanguard/middleware/auth")
        .header("host", "elsewhere")
        .body(())
        .unwrap()
        .into_parts();
    let digest = sha256(b"{}");
    PendingSignature {
        key: &key,
        origin: origin(1),
        service: "identity@2.3.0",
        replica: "identity-2b1d",
        target: HopTarget::Middleware("auth"),
        middleware_headers: &[],
    }
    .apply(&mut parts, Some(&digest))
    .unwrap();
    let value = parts.headers[SIGNATURE_HEADER].to_str().unwrap().to_owned();
    let t: u64 = value
        .split(';')
        .find_map(|field| field.strip_prefix("t="))
        .unwrap()
        .parse()
        .unwrap();
    let expected = key
        .sign(
            &SignatureFields {
                signed_at: t,
                origin: origin(1),
                service: "identity@2.3.0",
                replica: "identity-2b1d",
                target: HopTarget::Middleware("auth"),
                middleware_headers: &[],
            },
            &SignedRequest {
                method: &Method::POST,
                authority: b"10.0.5.3:8080",
                path_and_query: "/_vanguard/middleware/auth",
                headers: &HeaderMap::new(),
                body_sha256: Some(&digest),
            },
        )
        .unwrap();
    assert_eq!(value, expected.to_str().unwrap());
}

#[test]
fn request_signing_numbers_hops_and_records_names_once_in_first_set_order() {
    let mut signing = RequestSigning::default();
    assert_eq!(
        [signing.next_hop(), signing.next_hop(), signing.next_hop()],
        [0, 1, 2]
    );
    for name in ["x-user-id", "x-role", "x-user-id", "x-tenant", "x-role"] {
        signing.middleware_set(&HeaderName::from_static(name));
    }
    assert_eq!(
        signing.middleware_headers(),
        ["x-user-id", "x-role", "x-tenant"]
    );
    assert_eq!(signing.take_middleware_headers().len(), 3);
    assert!(signing.middleware_headers().is_empty());

    let mut saturated = RequestSigning {
        next_hop: u16::MAX - 1,
        middleware_headers: Vec::new(),
    };
    assert_eq!(
        [
            saturated.next_hop(),
            saturated.next_hop(),
            saturated.next_hop()
        ],
        [u16::MAX - 1, u16::MAX, u16::MAX]
    );
}
