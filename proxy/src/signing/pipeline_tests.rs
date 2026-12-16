//! Signed forwards through the production schedule: what the replica receives, the client
//! headers ingress removes, and the fail-closed answer without a key.

use super::testing::{Signed, verify_described};
use crate::{
    pipeline::exchange::Client,
    routing::Listener,
    upstream::{
        forward_tests::{Reply, Setup, base, get, send, send_from},
        testing::{Speaks, TestUpstream},
    },
};
use hyper::{Request, StatusCode, body::Bytes};
use serde_json::json;
use std::{
    net::IpAddr,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::task::LocalSet;
use vanguard_postgres::models::plugins;

fn request_transformer(config: serde_json::Value) -> plugins::Model {
    plugins::Model {
        id: "transformer".into(),
        service_id: "service".into(),
        route_id: None,
        name: "request-transformer".into(),
        config,
        enabled: true,
    }
}

fn signed(reply: &Reply) -> Signed {
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    verify_described(&reply.body)
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

mod forward {
    use super::*;

    #[tokio::test]
    async fn an_http1_forward_carries_one_signature_in_the_fixed_order() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = Setup::to(base(&upstream, "http")).gateway();
                let reply = send(&gateway, get("/r/items?x=1")).await;
                let signature = signed(&reply);
                assert_eq!(
                    signature.keys(),
                    ["k", "t", "i", "a", "s", "r", "rt", "l", "c"],
                    "no h without middleware"
                );
                assert_eq!(signature.get("k"), Some("1"));
                let t: u64 = signature.get("t").unwrap().parse().unwrap();
                assert!(now().abs_diff(t) <= 5, "t={t}");
                let id = signature.get("i").unwrap();
                assert!(
                    id.len() == 32
                        && id
                            .bytes()
                            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()),
                    "{id}"
                );
                assert_eq!(signature.get("a"), Some("0"));
                assert_eq!(signature.get("s"), Some("service@1.0.0"));
                assert_eq!(signature.get("r"), Some("replica"));
                assert_eq!(signature.get("rt"), Some("route"));
                assert_eq!(signature.get("l"), Some("proxy"));
                assert_eq!(signature.get("c"), Some("192.0.2.10"));
                // The signed text was rebuilt from what the replica received.
                assert_eq!(reply.body["uri"], "/base/r/items?x=1");
                assert_eq!(
                    reply.body["header_lines"]["host"],
                    json!([upstream.addr.to_string()])
                );
            })
            .await;
    }

    #[tokio::test]
    async fn a_grpc_forward_signs_the_http2_authority() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::H2c, Duration::ZERO).await;
                let gateway = Setup::to(format!("grpc://{}/", upstream.addr)).gateway();
                let request = Request::builder()
                    .method("POST")
                    .uri("/r/orders.v1.Orders/Get")
                    .header("host", "client.example")
                    .header("content-type", "application/grpc")
                    .header("te", "trailers")
                    .body(Bytes::from_static(b"\0\0\0\0\0"))
                    .unwrap();
                let reply = send(&gateway, request).await;
                assert_eq!(reply.body["version"], "HTTP/2.0");
                let signature = signed(&reply);
                assert_eq!(signature.get("rt"), Some("route"));
                assert_eq!(signature.get("a"), Some("0"));
                assert_eq!(
                    reply.body["uri"],
                    format!("http://{}/r/orders.v1.Orders/Get", upstream.addr)
                );
            })
            .await;
    }

    #[tokio::test]
    async fn the_listener_is_signed() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = Setup::to(base(&upstream, "http")).gateway();
                let client = Client {
                    peer: "192.0.2.10".parse().unwrap(),
                    listener: Listener::ProxyTls,
                };
                let reply = send_from(&gateway, get("/r"), client).await;
                assert_eq!(signed(&reply).get("l"), Some("proxy_tls"));
            })
            .await;
    }

    #[tokio::test]
    async fn c_is_the_resolved_client_ip() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = Setup {
                    trusted_proxies: vanguard_config::TrustedProxies::parse("10.0.0.0/8").unwrap(),
                    ..Setup::to(base(&upstream, "http"))
                }
                .gateway();
                let forwarded = || {
                    Request::builder()
                        .uri("/r")
                        .header("host", "client.example")
                        .header("x-forwarded-for", "203.0.113.7")
                        .body(Bytes::new())
                        .unwrap()
                };
                let from = |peer: &str| -> Client { peer.parse::<IpAddr>().unwrap().into() };
                let behind = send_from(&gateway, forwarded(), from("10.0.1.5")).await;
                assert_eq!(signed(&behind).get("c"), Some("203.0.113.7"));
                let untrusted = send_from(&gateway, forwarded(), from("198.51.100.9")).await;
                assert_eq!(signed(&untrusted).get("c"), Some("198.51.100.9"));
            })
            .await;
    }

    #[tokio::test]
    async fn the_signed_authority_and_path_are_the_ones_the_replica_receives() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                // `strip_path` and the replica's base path.
                let stripped = Setup {
                    strip_path: true,
                    ..Setup::to(base(&upstream, "http"))
                }
                .gateway();
                let reply = send(&stripped, get("/r/orders/7?x=1")).await;
                signed(&reply);
                assert_eq!(reply.body["uri"], "/base/orders/7?x=1");

                // `preserve_host`: the client's authority.
                let preserved = Setup {
                    preserve_host: true,
                    ..Setup::to(base(&upstream, "http"))
                }
                .gateway();
                let reply = send(&preserved, get("/r")).await;
                signed(&reply);
                assert_eq!(
                    reply.body["header_lines"]["host"],
                    json!(["client.example"])
                );

                // A plugin's rewritten path and host.
                let rewritten = Setup {
                    plugins: vec![request_transformer(json!({"replace": {
                        "uri": "/elsewhere",
                        "headers": ["host:replaced.example"],
                    }}))],
                    ..Setup::to(base(&upstream, "http"))
                }
                .gateway();
                let reply = send(&rewritten, get("/r/items?x=1")).await;
                signed(&reply);
                assert_eq!(reply.body["uri"], "/elsewhere?x=1");
                assert_eq!(
                    reply.body["header_lines"]["host"],
                    json!(["replaced.example"])
                );
            })
            .await;
    }

    #[tokio::test]
    async fn a_websocket_upgrade_request_is_signed() {
        LocalSet::new()
            .run_until(async {
                // The test upstream answers `200` instead of switching; the request it got
                // is what matters.
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = Setup::to(base(&upstream, "http")).gateway();
                let request = Request::builder()
                    .uri("/r/socket")
                    .header("host", "client.example")
                    .header("connection", "keep-alive, Upgrade, x-foo")
                    .header("upgrade", "WebSocket")
                    .header("x-foo", "1")
                    .header("sec-websocket-version", "13")
                    .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
                    .body(Bytes::new())
                    .unwrap();
                let reply = send(&gateway, request).await;
                signed(&reply);
                let lines = &reply.body["header_lines"];
                assert_eq!(lines["connection"], json!(["upgrade"]));
                assert_eq!(lines["upgrade"], json!(["websocket"]));
                assert!(lines.get("x-foo").is_none(), "{lines}");
            })
            .await;
    }
}

mod ingress {
    use super::*;

    #[tokio::test]
    async fn a_client_signature_never_reaches_the_upstream() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = Setup::to(base(&upstream, "http")).gateway();
                for names in [
                    &["vanguard-signature"][..],
                    &["Vanguard-Signature", "VANGUARD-SIGNATURE"],
                ] {
                    let mut request = Request::builder()
                        .uri("/r")
                        .header("host", "client.example");
                    for name in names {
                        request = request.header(*name, "v2;k=1;t=1;sig=AAAA");
                    }
                    let reply = send(&gateway, request.body(Bytes::new()).unwrap()).await;
                    // `verify_described` requires exactly one line, Vanguard's.
                    signed(&reply);
                }
            })
            .await;
    }

    #[tokio::test]
    async fn a_plugin_cannot_replace_the_signature() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = Setup {
                    plugins: vec![request_transformer(
                        json!({"add": {"headers": ["vanguard-signature:x"]}}),
                    )],
                    ..Setup::to(base(&upstream, "http"))
                }
                .gateway();
                let reply = send(&gateway, get("/r")).await;
                signed(&reply);
            })
            .await;
    }

    #[tokio::test]
    async fn a_client_cannot_remove_a_header_a_plugin_sets() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = Setup {
                    plugins: vec![request_transformer(
                        json!({"add": {"headers": ["x-tenant:a"]}}),
                    )],
                    ..Setup::to(base(&upstream, "http"))
                }
                .gateway();
                for client_value in [None, Some("b")] {
                    let mut request = Request::builder()
                        .uri("/r")
                        .header("host", "client.example")
                        .header("connection", "x-tenant");
                    if let Some(value) = client_value {
                        request = request.header("x-tenant", value);
                    }
                    let reply = send(&gateway, request.body(Bytes::new()).unwrap()).await;
                    signed(&reply);
                    assert_eq!(
                        reply.body["header_lines"]["x-tenant"],
                        json!(["a"]),
                        "client value {client_value:?}"
                    );
                }
            })
            .await;
    }

    #[tokio::test]
    async fn an_upstream_connection_option_is_removed_from_the_response() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = Setup::to(base(&upstream, "http")).gateway();
                let request = Request::builder()
                    .uri("/r")
                    .header("host", "client.example")
                    .header("x-want-connection-option", "x-up")
                    .body(Bytes::new())
                    .unwrap();
                let reply = send(&gateway, request).await;
                assert_eq!(reply.status, StatusCode::OK);
                assert!(reply.headers.get("x-up").is_none(), "{:?}", reply.headers);
                assert!(reply.headers.get("connection").is_none());
            })
            .await;
    }
}

mod fail_closed {
    use super::*;

    #[tokio::test]
    async fn without_a_key_the_client_gets_503_and_nothing_is_dialed() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                for signing_key in [
                    None,
                    // A row whose public key is not its private key's.
                    Some(vanguard_postgres::models::signing_keys::Model {
                        public_key: vec![0; 32],
                        ..crate::fixtures::signing_key_row()
                    }),
                ] {
                    let gateway = Setup {
                        signing_key,
                        ..Setup::to(base(&upstream, "http"))
                    }
                    .gateway();
                    let reply = send(&gateway, get("/r")).await;
                    assert_eq!(reply.status, StatusCode::SERVICE_UNAVAILABLE);
                    assert_eq!(
                        reply.body,
                        json!({"message": "The gateway has no signing key"})
                    );
                }
                assert_eq!(upstream.observed.accepted.get(), 0);
            })
            .await;
    }
}
