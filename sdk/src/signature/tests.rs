//! Every check with an injected clock, against signatures made with the RFC 8032 test key,
//! including the worked example that `vanguard-proxy` produces byte for byte.

use super::*;
use crate::admin::{GatewayPublicKey, ReplicaStatus};
use axum::http::Request;
use ring::signature::Ed25519KeyPair;
use std::cell::Cell;

/// RFC 8032 section 7.1, test 1.
const SEED: [u8; 32] = hex("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60");
const PUBLIC_KEY: [u8; 32] =
    hex("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a");
const PUBLIC_KEY_BASE64: &str = "11qYAYKxCrfVS_7TyWQHOg7hcvPapiMlrwIaaPcHURo";

/// The worked example (`gateway-signing` blueprint), pinned in the proxy's tests too.
const FORWARD_VECTOR: &str = "v2;k=1;t=1765843200;i=7f3a9c0e5b2d4f81000000000000002a;a=2;s=orders@1.8.0;r=orders-7f9c;rt=admin;l=proxy_tls;c=203.0.113.7;h=x-user-id;sig=2Au6nfXLcwY08R6b-nUTGMb3s6EmH2wjwkC9XoyMfMisrGPIK0NHRRjGj_ymq7gKG6PEXxZ0of6ZCjSh7UaJBA";
const CALLBACK_VECTOR: &str = "v2;k=1;t=1765843200;i=7f3a9c0e5b2d4f81000000000000002a;a=0;s=identity@2.3.0;r=identity-2b1d;m=auth;l=proxy_tls;c=203.0.113.7;sig=privMG57kDcYl7I2VQSRcIf-BR9hOJ1JAftjxl2IeZ2zpQXZ5NUnVBw1pIFtJf7sEbq2KhiSO7c1lnSRZ5dzDA";
const CALLBACK_BODY: &str = r#"{"method":"GET","authority":"api.example.com","path":"/orders/admin/refunds?status=open","headers":{"authorization":["Bearer t0k3n"]},"client_ip":"203.0.113.7","service":"orders","route":"admin","request_id":"7f3a9c0e5b2d4f81000000000000002a","middleware":"auth"}"#;
const T: u64 = 1_765_843_200;

const fn hex(text: &str) -> [u8; 32] {
    const fn digit(byte: u8) -> u8 {
        match byte {
            b'0'..=b'9' => byte - b'0',
            _ => byte - b'a' + 10,
        }
    }
    let text = text.as_bytes();
    let mut bytes = [0; 32];
    let mut index = 0;
    while index < 32 {
        bytes[index] = digit(text[2 * index]) << 4 | digit(text[2 * index + 1]);
        index += 1;
    }
    bytes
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

fn registration(service: &str, version: &str, replica: &str, provides: &[&str]) -> Registration {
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
        service: service.into(),
        replica_id: replica.into(),
        provided_middleware: provides.iter().map(|name| (*name).to_owned()).collect(),
    }
}

fn verifier(registration: &Registration) -> GatewayVerifier {
    // Nothing listens on the discard port: a refetch fails at once.
    let admin = AdminClient::new("http://127.0.0.1:9", registration.replica_id()).unwrap();
    GatewayVerifier::new(&admin, registration)
        .unwrap()
        .with_clock(now)
}

fn orders() -> GatewayVerifier {
    verifier(&registration("orders", "1.8.0", "orders-7f9c", &[]))
}

fn identity() -> GatewayVerifier {
    verifier(&registration(
        "identity",
        "2.3.0",
        "identity-2b1d",
        &["auth"],
    ))
}

/// The worked example's forward as `orders-7f9c` receives it, over HTTP/1.1.
fn forward(signature: &str) -> Parts {
    request("GET", "/orders/admin/refunds?status=open", "10.0.4.12:8080")
        .header("x-user-id", "u-42")
        .header(SIGNATURE_HEADER, signature)
        .body(())
        .unwrap()
        .into_parts()
        .0
}

fn callback(signature: &str) -> Parts {
    request("POST", "/_vanguard/middleware/auth", "10.0.5.3:8080")
        .header("content-type", "application/json")
        .header(SIGNATURE_HEADER, signature)
        .body(())
        .unwrap()
        .into_parts()
        .0
}

fn request(method: &str, path: &str, host: &str) -> axum::http::request::Builder {
    Request::builder()
        .method(method)
        .uri(path)
        .header("host", host)
}

/// Signs `prefix` (the fields before `;sig=`) over the given lines, as Vanguard does.
fn sign(prefix: &str, lines: &[&[u8]]) -> String {
    let key = Ed25519KeyPair::from_seed_and_public_key(&SEED, &PUBLIC_KEY).unwrap();
    let mut text = prefix.as_bytes().to_vec();
    for line in lines {
        text.push(b'\n');
        text.extend_from_slice(line);
    }
    let signature = URL_SAFE_NO_PAD.encode(key.sign(&text));
    format!("{prefix};sig={signature}")
}

/// A forward signature at `t` for `orders-7f9c`, over the worked example's request.
fn forward_at(t: u64, fields: &str) -> String {
    let prefix = format!("v2;k=1;t={t};i=7f3a9c0e5b2d4f81000000000000002a;{fields}");
    let mut lines: Vec<&[u8]> = vec![
        b"GET",
        b"10.0.4.12:8080",
        b"/orders/admin/refunds?status=open",
    ];
    if prefix.contains(";h=x-user-id") {
        lines.push(b"x-user-id:u-42");
    }
    sign(&prefix, &lines)
}

const ORDERS_FIELDS: &str =
    "a=2;s=orders@1.8.0;r=orders-7f9c;rt=admin;l=proxy_tls;c=203.0.113.7;h=x-user-id";

fn body_hash(body: &[u8]) -> String {
    digest(&SHA256, body)
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[tokio::test]
async fn the_worked_example_forward_is_accepted() {
    at(T + 10);
    let verified = orders().verify(&forward(FORWARD_VECTOR)).await.unwrap();
    assert_eq!(verified.service, "orders");
    assert_eq!(verified.version, "1.8.0");
    assert_eq!(verified.target, HopTarget::Route("admin".into()));
    assert_eq!(verified.route(), Some("admin"));
    assert_eq!(verified.middleware(), None);
    assert_eq!(verified.listener, Listener::ProxyTls);
    assert_eq!(verified.client_ip, "203.0.113.7".parse::<IpAddr>().unwrap());
    assert_eq!(verified.request_id, "7f3a9c0e5b2d4f81000000000000002a");
    assert_eq!(verified.hop, 2);
    assert_eq!(verified.signed_at, UNIX_EPOCH + Duration::from_secs(T));
    assert_eq!(verified.key_generation, 1);
    assert_eq!(verified.signed_headers, ["x-user-id"]);
    assert!(verified.is_signed_header(&HeaderName::from_static("x-user-id")));
    assert!(!verified.is_signed_header(&HeaderName::from_static("x-tenant")));
}

#[tokio::test]
async fn the_worked_example_callback_is_accepted_with_its_body() {
    at(T + 10);
    let verified = identity()
        .verify_callback(&callback(CALLBACK_VECTOR), CALLBACK_BODY.as_bytes())
        .await
        .unwrap();
    assert_eq!(verified.target, HopTarget::Middleware("auth".into()));
    assert_eq!(verified.middleware(), Some("auth"));
    assert_eq!(verified.hop, 0);
    assert!(verified.signed_headers.is_empty());
    assert_eq!(
        body_hash(CALLBACK_BODY.as_bytes()),
        "30580384a300f0df7be592c842d11392c8384b5374f3d845e6c97be07b485168"
    );
}

#[tokio::test]
async fn a_missing_or_repeated_header_is_refused() {
    let verifier = orders();
    let bare = request("GET", "/", "h").body(()).unwrap().into_parts().0;
    assert_eq!(
        verifier.verify(&bare).await.unwrap_err(),
        SignatureError::Missing
    );
    let mut twice = forward(FORWARD_VECTOR);
    twice
        .headers
        .append(SIGNATURE_HEADER, FORWARD_VECTOR.parse().unwrap());
    assert_eq!(
        verifier.verify(&twice).await.unwrap_err(),
        SignatureError::Malformed("repeated header")
    );
}

#[tokio::test]
async fn other_formats_are_unsupported() {
    let verifier = orders();
    for value in [
        "t=1765843200,v1=ab12",
        "v3;k=1;t=1765843200",
        "v2",
        "V2;k=1",
    ] {
        assert_eq!(
            verifier.verify(&forward(value)).await.unwrap_err(),
            SignatureError::UnsupportedFormat,
            "{value}"
        );
    }
}

#[tokio::test]
async fn malformed_fields_are_refused_before_any_key_lookup() {
    let verifier = orders();
    let sig = FORWARD_VECTOR.split_once(";sig=").unwrap().1;
    let with = |fields: &str| format!("v2;{fields};sig={sig}");
    let i = "i=7f3a9c0e5b2d4f81000000000000002a";
    let cases: [(String, &str); 25] = [
        (
            with(&format!(
                "t=1;k=1;{i};a=2;s=orders@1.8.0;r=x;rt=admin;l=proxy;c=1.2.3.4"
            )),
            "fields out of order",
        ),
        (
            with(&format!(
                "k=1;t=1;{i};a=2;s=orders@1.8.0;r=x;rt=admin;l=proxy;c=1.2.3.4;x=1"
            )),
            "fields out of order",
        ),
        (
            with(&format!(
                "k=1;t=1;{i};a=2;s=orders@1.8.0;r=x;rt=admin;l=proxy;c=1.2.3.4;c=1.2.3.4"
            )),
            "fields out of order",
        ),
        (
            with(&format!(
                "k=1;t=1;{i};a=2;s=orders@1.8.0;r=x;rt=admin;m=auth;l=proxy;c=1.2.3.4"
            )),
            "fields out of order",
        ),
        (
            with(&format!(
                "k=1;t=1;{i};a=2;s=orders@1.8.0;r=x;l=proxy;c=1.2.3.4"
            )),
            "fields out of order",
        ),
        (
            with(&format!(
                "k=1;t=1;{i};a=2;s=orders@1.8.0;r=x;rt=admin;l=proxy"
            )),
            "fields out of order",
        ),
        (
            with(&format!(
                "k=1;t=1;{i};a=2;s=orders@1.8.0;r;rt=admin;l=proxy;c=1.2.3.4"
            )),
            "field without a value",
        ),
        (
            with(&format!(
                "k=01;t=1;{i};a=2;s=orders@1.8.0;r=x;rt=admin;l=proxy;c=1.2.3.4"
            )),
            "k",
        ),
        (
            with(&format!(
                "k=0;t=1;{i};a=2;s=orders@1.8.0;r=x;rt=admin;l=proxy;c=1.2.3.4"
            )),
            "k",
        ),
        (
            with(&format!(
                "k=1;t=01;{i};a=2;s=orders@1.8.0;r=x;rt=admin;l=proxy;c=1.2.3.4"
            )),
            "t",
        ),
        (
            with(
                "k=1;t=1;i=7F3A9C0E5B2D4F81000000000000002A;a=2;s=orders@1.8.0;r=x;rt=admin;l=proxy;c=1.2.3.4",
            ),
            "i",
        ),
        (
            with("k=1;t=1;i=7f3a;a=2;s=orders@1.8.0;r=x;rt=admin;l=proxy;c=1.2.3.4"),
            "i",
        ),
        (
            with(&format!(
                "k=1;t=1;{i};a=02;s=orders@1.8.0;r=x;rt=admin;l=proxy;c=1.2.3.4"
            )),
            "a",
        ),
        (
            with(&format!(
                "k=1;t=1;{i};a=65536;s=orders@1.8.0;r=x;rt=admin;l=proxy;c=1.2.3.4"
            )),
            "a",
        ),
        (
            with(&format!(
                "k=1;t=1;{i};a=2;s=orders;r=x;rt=admin;l=proxy;c=1.2.3.4"
            )),
            "s",
        ),
        (
            with(&format!(
                "k=1;t=1;{i};a=2;s=orders@1.8;r=x;rt=admin;l=proxy;c=1.2.3.4"
            )),
            "s",
        ),
        (
            with(&format!(
                "k=1;t=1;{i};a=2;s=orders@1.8.0;r=a/b;rt=admin;l=proxy;c=1.2.3.4"
            )),
            "r",
        ),
        (
            with(&format!(
                "k=1;t=1;{i};a=2;s=orders@1.8.0;r=x;rt=a/b;l=proxy;c=1.2.3.4"
            )),
            "rt or m",
        ),
        (
            with(&format!(
                "k=1;t=1;{i};a=2;s=orders@1.8.0;r=x;rt=admin;l=public;c=1.2.3.4"
            )),
            "l",
        ),
        (
            with(&format!(
                "k=1;t=1;{i};a=2;s=orders@1.8.0;r=x;rt=admin;l=proxy;c=client"
            )),
            "c",
        ),
        (
            with(&format!(
                "k=1;t=1;{i};a=2;s=orders@1.8.0;r=x;rt=admin;l=proxy;c=1.2.3.4;h=X-User-Id"
            )),
            "h",
        ),
        (
            with(&format!(
                "k=1;t=1;{i};a=2;s=orders@1.8.0;r=x;rt=admin;l=proxy;c=1.2.3.4;h=x-a,"
            )),
            "h",
        ),
        (
            with(&format!(
                "k=1;t=1;{i};a=2;s=orders@1.8.0;r=x;m=auth;l=proxy;c=1.2.3.4;h=x-a"
            )),
            "h on a callback",
        ),
        (
            format!("v2;k=1;t=1;{i};a=2;s=orders@1.8.0;r=x;rt=admin;l=proxy;c=1.2.3.4;sig=short"),
            "sig",
        ),
        (
            format!("v2;k=1;t=1;{i};a=2;s=orders@1.8.0;r=x;rt=admin;l=proxy;c=1.2.3.4"),
            "sig",
        ),
    ];
    for (value, reason) in cases {
        assert_eq!(
            verifier.verify(&forward(&value)).await.unwrap_err(),
            SignatureError::Malformed(reason),
            "{value}"
        );
    }
    // 86 characters that are not base64url, and a value that is not visible ASCII.
    let bad_chars = FORWARD_VECTOR.replace("2Au6nfXL", "2Au6nf+/");
    assert_eq!(
        verifier.verify(&forward(&bad_chars)).await.unwrap_err(),
        SignatureError::Malformed("sig")
    );
    let mut spaced = forward(FORWARD_VECTOR);
    spaced.headers.insert(
        SIGNATURE_HEADER,
        FORWARD_VECTOR.replace(";a=2", "; a=2").parse().unwrap(),
    );
    assert_eq!(
        verifier.verify(&spaced).await.unwrap_err(),
        SignatureError::Malformed("not visible ASCII")
    );
}

#[tokio::test]
async fn an_unknown_generation_is_refused_when_admin_cannot_supply_it() {
    at(T + 10);
    let value = FORWARD_VECTOR.replace("v2;k=1;", "v2;k=2;");
    assert_eq!(
        orders().verify(&forward(&value)).await.unwrap_err(),
        SignatureError::UnknownKey(2)
    );
}

#[tokio::test]
async fn the_window_is_5_seconds_before_t_to_35_after() {
    let verifier = orders();
    for accepted in [T - 5, T, T + 35] {
        at(accepted);
        verifier
            .verify(&forward(FORWARD_VECTOR))
            .await
            .unwrap_or_else(|error| panic!("at {accepted}: {error}"));
    }
    for refused in [T - 6, T + 36] {
        at(refused);
        assert_eq!(
            verifier.verify(&forward(FORWARD_VECTOR)).await.unwrap_err(),
            SignatureError::OutsideWindow {
                signed_at: T,
                now: refused
            }
        );
    }
}

#[tokio::test]
async fn another_service_version_or_replica_is_refused() {
    at(T + 10);
    let newer = verifier(&registration("orders", "1.9.0", "orders-7f9c", &[]));
    assert_eq!(
        newer.verify(&forward(FORWARD_VECTOR)).await.unwrap_err(),
        SignatureError::WrongService {
            signed: "orders@1.8.0".into(),
            expected: "orders@1.9.0".into()
        }
    );
    let other = verifier(&registration("orders", "1.8.0", "orders-8a01", &[]));
    assert_eq!(
        other.verify(&forward(FORWARD_VECTOR)).await.unwrap_err(),
        SignatureError::WrongReplica {
            signed: "orders-7f9c".into(),
            expected: "orders-8a01".into()
        }
    );
}

#[tokio::test]
async fn a_signature_only_opens_its_own_entry_point() {
    at(T + 10);
    // A callback signature at an upstream entry point.
    let identity_upstream = verifier(&registration("identity", "2.3.0", "identity-2b1d", &[]));
    assert_eq!(
        identity_upstream
            .verify(&callback(CALLBACK_VECTOR))
            .await
            .unwrap_err(),
        SignatureError::NotAForward("auth".into())
    );
    // A forward signature at the callback router.
    let orders_callback = verifier(&registration("orders", "1.8.0", "orders-7f9c", &["auth"]));
    assert_eq!(
        orders_callback
            .verify_callback(&forward(FORWARD_VECTOR), b"{}")
            .await
            .unwrap_err(),
        SignatureError::NotACallback("admin".into())
    );
    // A callback for middleware this service does not provide.
    assert_eq!(
        verifier(&registration(
            "identity",
            "2.3.0",
            "identity-2b1d",
            &["audit"]
        ))
        .verify_callback(&callback(CALLBACK_VECTOR), CALLBACK_BODY.as_bytes())
        .await
        .unwrap_err(),
        SignatureError::UnknownMiddleware("auth".into())
    );
}

#[tokio::test]
async fn any_change_to_the_signed_request_is_a_bad_signature() {
    at(T + 10);
    let verifier = orders();
    let changed = |method: &str, path: &str, host: &str, users: &[&str]| {
        let mut builder = request(method, path, host);
        for user in users {
            builder = builder.header("x-user-id", *user);
        }
        builder
            .header(SIGNATURE_HEADER, FORWARD_VECTOR)
            .body(())
            .unwrap()
            .into_parts()
            .0
    };
    let path = "/orders/admin/refunds?status=open";
    for parts in [
        changed(
            "GET",
            "/orders/admin/refunds?status=all",
            "10.0.4.12:8080",
            &["u-42"],
        ),
        changed(
            "GET",
            "/orders/admin/refund?status=open",
            "10.0.4.12:8080",
            &["u-42"],
        ),
        changed("POST", path, "10.0.4.12:8080", &["u-42"]),
        changed("GET", path, "api.example.com", &["u-42"]),
        changed("GET", path, "10.0.4.12:8080", &["admin"]),
        changed("GET", path, "10.0.4.12:8080", &["u-42", "admin"]),
        changed("GET", path, "10.0.4.12:8080", &[]),
    ] {
        assert_eq!(
            verifier.verify(&parts).await.unwrap_err(),
            SignatureError::BadSignature,
            "{} {} {:?}",
            parts.method,
            parts.uri,
            parts.headers
        );
    }
    // A changed field is a different signed prefix.
    let other_hop = FORWARD_VECTOR.replace(";a=2;", ";a=3;");
    assert_eq!(
        verifier.verify(&forward(&other_hop)).await.unwrap_err(),
        SignatureError::BadSignature
    );
    // One byte of a callback body.
    let mut body = CALLBACK_BODY.as_bytes().to_vec();
    body[10] ^= 1;
    assert_eq!(
        identity()
            .verify_callback(&callback(CALLBACK_VECTOR), &body)
            .await
            .unwrap_err(),
        SignatureError::BadSignature
    );
}

#[tokio::test]
async fn the_authority_comes_from_the_uri_and_the_path_from_original_uri() {
    at(T + 10);
    // HTTP/2: the URI carries the authority, and a nested router saw a shorter path.
    let mut parts = Request::get("http://10.0.4.12:8080/refunds?status=open")
        .header("x-user-id", "u-42")
        .header(SIGNATURE_HEADER, FORWARD_VECTOR)
        .body(())
        .unwrap()
        .into_parts()
        .0;
    assert_eq!(
        orders().verify(&parts).await.unwrap_err(),
        SignatureError::BadSignature
    );
    parts.extensions.insert(OriginalUri(
        "http://10.0.4.12:8080/orders/admin/refunds?status=open"
            .parse()
            .unwrap(),
    ));
    orders().verify(&parts).await.unwrap();
}

#[tokio::test]
async fn a_client_header_not_named_in_h_is_not_signed() {
    at(T + 10);
    let value = forward_at(
        T,
        "a=0;s=orders@1.8.0;r=orders-7f9c;rt=admin;l=proxy;c=192.0.2.10",
    );
    let mut parts = forward(&value);
    parts.headers.insert("x-tenant", "a".parse().unwrap());
    let verified = orders().verify(&parts).await.unwrap();
    assert!(verified.signed_headers.is_empty());
    assert!(!verified.is_signed_header(&HeaderName::from_static("x-tenant")));
    assert!(!verified.is_signed_header(&HeaderName::from_static("x-user-id")));
}

mod replay_cache {
    use super::*;

    fn cached(capacity: usize) -> GatewayVerifier {
        orders().with_replay_cache(NonZeroUsize::new(capacity).unwrap())
    }

    #[tokio::test]
    async fn a_second_use_of_a_signature_is_refused() {
        at(T + 10);
        let verifier = cached(16);
        verifier.verify(&forward(FORWARD_VECTOR)).await.unwrap();
        assert_eq!(
            verifier.verify(&forward(FORWARD_VECTOR)).await.unwrap_err(),
            SignatureError::Replayed {
                request_id: "7f3a9c0e5b2d4f81000000000000002a".into(),
                hop: 2
            }
        );
        // Clones share the cache.
        assert!(matches!(
            verifier.clone().verify(&forward(FORWARD_VECTOR)).await,
            Err(SignatureError::Replayed { .. })
        ));
    }

    #[tokio::test]
    async fn without_the_cache_both_requests_pass() {
        at(T + 10);
        let verifier = orders();
        verifier.verify(&forward(FORWARD_VECTOR)).await.unwrap();
        verifier.verify(&forward(FORWARD_VECTOR)).await.unwrap();
    }

    #[tokio::test]
    async fn bad_signatures_leave_no_entry() {
        at(T + 10);
        let verifier = cached(1);
        let forged = forward(&FORWARD_VECTOR.replace("2Au6nfXL", "3Au6nfXL"));
        for _ in 0..3 {
            assert_eq!(
                verifier.verify(&forged).await.unwrap_err(),
                SignatureError::BadSignature
            );
        }
        // The single slot is still free for the genuine request.
        verifier.verify(&forward(FORWARD_VECTOR)).await.unwrap();
    }

    #[tokio::test]
    async fn a_full_cache_refuses_new_requests_until_entries_expire() {
        at(T + 10);
        let verifier = cached(2);
        let hop = |a: u16| forward_at(T, &ORDERS_FIELDS.replace("a=2", &format!("a={a}")));
        verifier.verify(&forward(&hop(1))).await.unwrap();
        verifier.verify(&forward(&hop(2))).await.unwrap();
        assert_eq!(
            verifier.verify(&forward(&hop(3))).await.unwrap_err(),
            SignatureError::ReplayCacheFull
        );
        // At `t + 35` the entries are still live; later they are purged, and a request
        // signed later fits.
        at(T + 35);
        assert_eq!(
            verifier.verify(&forward(&hop(3))).await.unwrap_err(),
            SignatureError::ReplayCacheFull
        );
        at(T + 36);
        let later = forward_at(T + 30, &ORDERS_FIELDS.replace("a=2", "a=3"));
        verifier.verify(&forward(&later)).await.unwrap();
        let entries = verifier.replays.as_ref().unwrap().entries.lock().unwrap();
        assert_eq!(entries.seen.len(), 1);
        assert_eq!(entries.expiries.len(), 1);
    }
}

#[test]
fn keys_that_cannot_verify_are_refused_when_the_verifier_is_built() {
    let admin = AdminClient::new("http://127.0.0.1:9", "orders-7f9c").unwrap();
    let with_key = |key: GatewayPublicKey| {
        let mut registration = registration("orders", "1.8.0", "orders-7f9c", &[]);
        registration.signing_keys = vec![key];
        GatewayVerifier::new(&admin, &registration).err()
    };
    let good = registration("orders", "1.8.0", "orders-7f9c", &[]).signing_keys[0].clone();
    for key in [
        GatewayPublicKey {
            algorithm: "rsa".into(),
            ..good.clone()
        },
        GatewayPublicKey {
            public_key: "AAAA".into(),
            ..good.clone()
        },
        GatewayPublicKey {
            public_key: format!("{PUBLIC_KEY_BASE64}="),
            ..good.clone()
        },
        GatewayPublicKey {
            generation: 0,
            ..good.clone()
        },
    ] {
        assert!(
            matches!(with_key(key.clone()), Some(Error::InvalidSigningKey(_))),
            "{key:?}"
        );
    }
    assert!(with_key(good).is_none());
}

#[test]
fn log_fields_name_the_request_but_never_echo_the_header() {
    let parts = forward(FORWARD_VECTOR);
    assert_eq!(
        log_fields(&parts),
        ("7f3a9c0e5b2d4f81000000000000002a".into(), "2".into())
    );
    let hostile = forward("v2;i=../../etc/passwd;a=999999;sig=x");
    assert_eq!(log_fields(&hostile), ("-".into(), "-".into()));
}
