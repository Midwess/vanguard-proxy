//! Vanguard's request headers through the production schedule: what the replica
//! receives, the client headers ingress removes, and the fail-closed answer without a key.

use crate::{
    pipeline::exchange::Client,
    routing::Listener,
    upstream::{
        forward_tests::{Reply, Setup, base, get, send, send_from},
        testing::{Speaks, TestUpstream},
    },
};
use hyper::{Request, StatusCode, body::Bytes};
use serde_json::{Value, json};
use std::{net::IpAddr, time::Duration};
use tokio::task::LocalSet;
use vanguard_postgres::models::plugins;

fn request_transformer(config: Value) -> plugins::Model {
    plugins::Model {
        id: "transformer".into(),
        service_id: "service".into(),
        route_id: None,
        name: "request-transformer".into(),
        config,
        enabled: true,
    }
}

/// Every `vanguard-*` header the replica received, line by line.
fn gateway_lines(reply: &Reply) -> Value {
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    let mut lines = serde_json::Map::new();
    for (name, values) in reply.body["header_lines"].as_object().unwrap() {
        if name.starts_with("vanguard-") {
            lines.insert(name.clone(), values.clone());
        }
    }
    Value::Object(lines)
}

fn is_request_id(value: &Value) -> bool {
    value.as_str().is_some_and(|id| {
        id.len() == 32
            && id
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    })
}

mod forward {
    use super::*;

    #[tokio::test]
    async fn an_http1_forward_carries_vanguards_four_headers() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = Setup::to(base(&upstream, "http")).gateway();
                let reply = send(&gateway, get("/r/items?x=1")).await;
                let lines = gateway_lines(&reply);
                let request_id = lines["vanguard-request-id"][0].clone();
                assert!(is_request_id(&request_id), "{request_id}");
                assert_eq!(
                    lines,
                    json!({
                        "vanguard-client-ip": ["192.0.2.10"],
                        "vanguard-request-id": [request_id],
                        "vanguard-route": ["route"],
                        "vanguard-listener": ["proxy"],
                    })
                );
                assert_eq!(reply.body["uri"], "/base/r/items?x=1");
            })
            .await;
    }

    #[tokio::test]
    async fn a_grpc_forward_carries_them_over_http2() {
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
                let lines = gateway_lines(&reply);
                assert_eq!(lines["vanguard-route"], json!(["route"]));
                assert_eq!(lines["vanguard-client-ip"], json!(["192.0.2.10"]));
            })
            .await;
    }

    #[tokio::test]
    async fn the_listener_is_the_one_the_client_used() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = Setup::to(base(&upstream, "http")).gateway();
                let client = Client {
                    peer: "192.0.2.10".parse().unwrap(),
                    listener: Listener::ProxyTls,
                };
                let reply = send_from(&gateway, get("/r"), client).await;
                assert_eq!(
                    gateway_lines(&reply)["vanguard-listener"],
                    json!(["proxy_tls"])
                );
            })
            .await;
    }

    #[tokio::test]
    async fn the_client_ip_is_the_resolved_one() {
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
                assert_eq!(
                    gateway_lines(&behind)["vanguard-client-ip"],
                    json!(["203.0.113.7"])
                );
                let untrusted = send_from(&gateway, forwarded(), from("198.51.100.9")).await;
                assert_eq!(
                    gateway_lines(&untrusted)["vanguard-client-ip"],
                    json!(["198.51.100.9"])
                );
            })
            .await;
    }

    #[tokio::test]
    async fn a_websocket_upgrade_request_carries_them() {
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
                assert_eq!(gateway_lines(&reply)["vanguard-route"], json!(["route"]));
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
    async fn a_clients_vanguard_headers_never_reach_the_upstream() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = Setup::to(base(&upstream, "http")).gateway();
                let request = Request::builder()
                    .uri("/r")
                    .header("host", "client.example")
                    .header("Vanguard-Client-Ip", "10.0.0.1")
                    .header("vanguard-route", "admin")
                    .header("VANGUARD-REQUEST-ID", "forged")
                    .header("vanguard-user", "root")
                    .header("vanguard-signature", "v2;k=1;t=1;sig=AAAA")
                    .body(Bytes::new())
                    .unwrap();
                let reply = send(&gateway, request).await;
                let lines = gateway_lines(&reply);
                assert_eq!(
                    lines.as_object().unwrap().keys().collect::<Vec<_>>(),
                    [
                        "vanguard-client-ip",
                        "vanguard-listener",
                        "vanguard-request-id",
                        "vanguard-route"
                    ]
                );
                assert_eq!(lines["vanguard-client-ip"], json!(["192.0.2.10"]));
                assert_eq!(lines["vanguard-route"], json!(["route"]));
                assert!(is_request_id(&lines["vanguard-request-id"][0]));
            })
            .await;
    }

    #[tokio::test]
    async fn a_plugin_cannot_replace_vanguards_headers() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = Setup {
                    plugins: vec![request_transformer(
                        json!({"add": {"headers": ["vanguard-route:admin", "vanguard-client-ip:10.0.0.1"]}}),
                    )],
                    ..Setup::to(base(&upstream, "http"))
                }
                .gateway();
                let reply = send(&gateway, get("/r")).await;
                let lines = gateway_lines(&reply);
                assert_eq!(lines["vanguard-route"], json!(["route"]));
                assert_eq!(lines["vanguard-client-ip"], json!(["192.0.2.10"]));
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
                    assert_eq!(reply.status, StatusCode::OK);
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

/// `x-internal*` headers: gateway-to-app data that only travels toward the replica.
mod internal {
    use super::*;
    use http_body_util::BodyExt;
    use hyper::{HeaderMap, Version};

    /// The names starting with `x-internal` among `names`.
    fn internal<'a>(names: impl IntoIterator<Item = &'a str>) -> Vec<&'a str> {
        names
            .into_iter()
            .filter(|name| name.starts_with("x-internal"))
            .collect()
    }

    fn response_transformer(add: &[&str]) -> plugins::Model {
        plugins::Model {
            id: "response-transformer".into(),
            service_id: "service".into(),
            route_id: None,
            name: "response-transformer".into(),
            config: json!({"add": {"headers": add}}),
            enabled: true,
        }
    }

    /// A port nothing listens on: connecting is refused.
    fn closed_port() -> std::net::SocketAddr {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
    }

    #[tokio::test]
    async fn a_clients_internal_headers_never_reach_the_upstream() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = Setup::to(base(&upstream, "http")).gateway();
                let request = Request::builder()
                    .uri("/r")
                    .header("host", "client.example")
                    .header("X-Internal-User", "root")
                    .header("x-internal-user", "admin")
                    .header("X-INTERNAL-Foo", "1")
                    .header("x-internal", "bare")
                    .header("x-intern", "kept")
                    .header("internal-x", "kept")
                    .body(Bytes::new())
                    .unwrap();
                let reply = send(&gateway, request).await;
                assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
                let lines = reply.body["header_lines"].as_object().unwrap();
                assert_eq!(
                    internal(lines.keys().map(String::as_str)),
                    Vec::<&str>::new()
                );
                assert_eq!(lines["x-intern"], json!(["kept"]));
                assert_eq!(lines["internal-x"], json!(["kept"]));
            })
            .await;
    }

    #[tokio::test]
    async fn a_plugin_may_send_an_internal_header_to_the_upstream() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = Setup {
                    plugins: vec![request_transformer(
                        json!({"add": {"headers": ["x-internal-tenant:a"]}}),
                    )],
                    ..Setup::to(base(&upstream, "http"))
                }
                .gateway();
                // The client's own value is gone before the plugin runs, so `add` writes.
                let request = Request::builder()
                    .uri("/r")
                    .header("host", "client.example")
                    .header("x-internal-tenant", "forged")
                    .body(Bytes::new())
                    .unwrap();
                let reply = send(&gateway, request).await;
                assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
                assert_eq!(
                    reply.body["header_lines"]["x-internal-tenant"],
                    json!(["a"])
                );
                assert!(reply.headers.get("x-internal-tenant").is_none());
            })
            .await;
    }

    /// An upstream answer that sets internal headers and cookies, from an HTTP/1.1 and an
    /// h2c replica, to an HTTP/1.1 and an HTTP/2 client.
    #[tokio::test]
    async fn an_upstreams_internal_headers_never_reach_the_client() {
        LocalSet::new()
            .run_until(async {
                for (speaks, scheme) in [(Speaks::Http1, "http"), (Speaks::H2c, "grpc")] {
                    let upstream = TestUpstream::start(speaks, Duration::ZERO).await;
                    let gateway = Setup::to(base(&upstream, scheme)).gateway();
                    for version in [Version::HTTP_11, Version::HTTP_2] {
                        let request = Request::builder()
                            .version(version)
                            .uri("http://client.example/r")
                            .header("x-want-response-header", "X-Internal-Debug: trace-7")
                            .header("x-want-response-header", "x-internal-user: u-42")
                            .header("x-want-response-header", "X-INTERNAL: bare")
                            .header("x-want-response-header", "set-cookie: b=2")
                            .header("x-want-response-header", "x-public: kept")
                            .header("x-want-set-cookie", "a=1")
                            .body(Bytes::new())
                            .unwrap();
                        let reply = send(&gateway, request).await;
                        let case = format!("{speaks:?} replica, {version:?} client");
                        assert_eq!(reply.status, StatusCode::OK, "{case}: {}", reply.body);
                        assert_eq!(
                            internal(reply.headers.keys().map(|name| name.as_str())),
                            Vec::<&str>::new(),
                            "{case}"
                        );
                        let cookies: Vec<_> = reply.headers.get_all("set-cookie").iter().collect();
                        assert_eq!(cookies, ["a=1", "b=2"], "{case}");
                        assert_eq!(reply.headers["x-public"], "kept", "{case}");
                    }
                }
            })
            .await;
    }

    #[tokio::test]
    async fn internal_trailers_never_reach_the_client() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::H2c, Duration::ZERO).await;
                let gateway = Setup::to(format!("grpc://{}/", upstream.addr)).gateway();
                let request = Request::builder()
                    .version(Version::HTTP_2)
                    .method("POST")
                    .uri("http://client.example/r/orders.v1.Orders/Get")
                    .header("content-type", "application/grpc")
                    .header("te", "trailers")
                    .header("x-want-trailers", "1")
                    .header("x-want-trailer", "x-internal-trace: t-1")
                    .header("x-want-trailer", "X-Internal-Cost: 3")
                    .header("x-want-trailer", "x-public-trailer: kept")
                    .body(Bytes::from_static(b"\0\0\0\0\0"))
                    .unwrap();
                let response = gateway.handle(request, crate::fixtures::client()).await;
                assert_eq!(response.status(), StatusCode::OK);
                let trailers: HeaderMap = response
                    .into_body()
                    .collect()
                    .await
                    .unwrap()
                    .trailers()
                    .cloned()
                    .expect("trailers");
                let mut names: Vec<_> = trailers.keys().map(|name| name.as_str()).collect();
                names.sort_unstable();
                assert_eq!(names, ["grpc-message", "grpc-status", "x-public-trailer"]);
                assert_eq!(trailers["grpc-status"], "0");
            })
            .await;
    }

    /// A Response-phase plugin may add an internal header; it never reaches the client,
    /// on an upstream answer or on a local one.
    #[tokio::test]
    async fn plugin_added_internal_headers_never_reach_the_client() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let added = || {
                    vec![response_transformer(&[
                        "x-internal-plugin:1",
                        "X-Internal-Other:2",
                        "x-plugin:1",
                    ])]
                };
                let cases = [
                    (base(&upstream, "http"), true, StatusCode::OK),
                    (
                        format!("http://{}/", closed_port()),
                        true,
                        StatusCode::BAD_GATEWAY,
                    ),
                    (
                        base(&upstream, "http"),
                        false,
                        StatusCode::SERVICE_UNAVAILABLE,
                    ),
                ];
                for (url, with_replica, status) in cases {
                    let gateway = Setup {
                        plugins: added(),
                        with_replica,
                        ..Setup::to(url)
                    }
                    .gateway();
                    let reply = send(&gateway, get("/r")).await;
                    assert_eq!(reply.status, status, "{}", reply.body);
                    assert_eq!(
                        internal(reply.headers.keys().map(|name| name.as_str())),
                        Vec::<&str>::new(),
                        "{status}"
                    );
                    assert_eq!(reply.headers["x-plugin"], "1", "{status}");
                }
            })
            .await;
    }
}
