//! Each plugin through the real listener: a gateway bound to an ephemeral port, real TCP
//! clients, and a local upstream. Complements the handler-level cases adapted from Kong
//! 3.9.5 with what only the socket path shows: the client address the listener reports,
//! the client IP a trusted proxy forwards, answers sent before a body is read, streamed
//! upstream bodies, h2 clients, and CORS on responses the gateway generates for upstream
//! failures.

use crate::{
    Gateway, ProxyConfig,
    routing::Snapshot,
    tests::exchange_raw,
    upstream::testing::{Speaks, TestUpstream},
};
use http_body_util::{BodyExt, Empty};
use hyper::{HeaderMap, Request, StatusCode, body::Bytes, client::conn};
use hyper_util::rt::{TokioExecutor, TokioIo};
use serde_json::{Value, json};
use std::{error::Error, net::SocketAddr, time::Duration};
use tokio::{net::TcpStream, task::LocalSet, time::timeout};
use vanguard_config::TrustedProxies;
use vanguard_postgres::{
    models::{plugins, replica_group_memberships, replica_groups, replicas, routes, services},
    routing::SnapshotRows,
};

type TestResult = Result<(), Box<dyn Error>>;

/// Route names, each with its own path prefix and plugin, on service `live`.
const LIVE_ROUTES: [&str; 7] = [
    "plain", "cors", "denied", "limited", "request", "response", "size",
];

fn snapshot(live: SocketAddr, dead: SocketAddr) -> Result<Snapshot, Box<dyn Error>> {
    let mut rows = SnapshotRows {
        revision: 1,
        signing_key: Some(crate::fixtures::signing_key_row()),
        ..Default::default()
    };
    for (service, url) in [
        ("live", format!("http://{live}/")),
        ("dead", format!("http://{dead}/")),
    ] {
        rows.services.push(services::Model {
            id: service.into(),
            name: service.into(),
            retries: 0,
            ..crate::fixtures::service()
        });
        rows.replicas.push(replicas::Model {
            readiness_path: None,
            service_id: service.into(),
            id: format!("{service}-replica"),
            ip: None,
            url,
            weight: 1,
            ..crate::fixtures::replica()
        });
    }
    let routes = LIVE_ROUTES
        .iter()
        .map(|name| ("live", *name))
        .chain([("dead", "unreachable")]);
    for (service, name) in routes {
        rows.routes.push(routes::Model {
            id: name.into(),
            service_id: service.into(),
            name: format!("listener-{name}"),
            path_prefix: Some(format!("/{name}")),
            ..crate::fixtures::route()
        });
        rows.replica_groups.push(replica_groups::Model {
            id: format!("{name}-group"),
            service_id: service.into(),
            route_id: name.into(),
            name: name.into(),
            priority: 0,
        });
        rows.memberships.push(replica_group_memberships::Model {
            service_id: service.into(),
            replica_id: format!("{service}-replica"),
            replica_group_id: format!("{name}-group"),
        });
    }
    let cors = json!({"origins": ["https://app.example"], "credentials": true, "exposed_headers": ["x-exposed"]});
    let plugin = |service: &str, route: Option<&str>, name: &str, config: Value| plugins::Model {
        id: format!("{}-{name}", route.unwrap_or(service)),
        service_id: service.into(),
        route_id: route.map(Into::into),
        name: name.into(),
        config,
        enabled: true,
    };
    rows.plugins = vec![
        plugin(
            "live",
            None,
            "correlation-id",
            json!({"echo_downstream": true}),
        ),
        plugin("live", Some("cors"), "cors", cors.clone()),
        plugin("live", Some("denied"), "cors", cors.clone()),
        plugin(
            "live",
            Some("denied"),
            "ip-restriction",
            json!({"deny": ["127.0.0.1", "::1"]}),
        ),
        plugin("live", Some("limited"), "rate-limiting", json!({"hour": 2})),
        plugin(
            "live",
            Some("request"),
            "request-transformer",
            json!({
                "replace": {"uri": "/rewritten"},
                "add": {"headers": ["x-added:yes"], "querystring": ["q:1"]},
                "remove": {"headers": ["x-secret"]}
            }),
        ),
        plugin(
            "live",
            Some("response"),
            "response-transformer",
            json!({"add": {"headers": ["x-added:yes"]}, "append": {"headers": ["x-multi:a", "x-multi:b"]}}),
        ),
        plugin(
            "live",
            Some("size"),
            "request-size-limiting",
            json!({"allowed_payload_size": 1, "size_unit": "bytes"}),
        ),
        plugin("dead", Some("unreachable"), "cors", cors),
    ];
    Ok(Snapshot::compile(rows)?)
}

struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
}

impl Reply {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap_or(Value::Null)
    }

    fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(|value| value.to_str().unwrap())
    }
}

/// One HTTP/1.1 connection, reused for every request it sends.
struct Client(conn::http1::SendRequest<Empty<Bytes>>);

impl Client {
    async fn connect(proxy: SocketAddr) -> Result<Self, Box<dyn Error>> {
        let (sender, connection) =
            conn::http1::handshake(TokioIo::new(TcpStream::connect(proxy).await?)).await?;
        tokio::task::spawn_local(connection);
        Ok(Self(sender))
    }

    async fn send(
        &mut self,
        request: hyper::http::request::Builder,
    ) -> Result<Reply, Box<dyn Error>> {
        let response = self
            .0
            .send_request(request.header("host", "gateway.test").body(Empty::new())?)
            .await?;
        let (head, body) = response.into_parts();
        Ok(Reply {
            status: head.status,
            headers: head.headers,
            body: body.collect().await?.to_bytes(),
        })
    }
}

fn get(path: &str) -> hyper::http::request::Builder {
    Request::builder().uri(path)
}

async fn probe(proxy: SocketAddr, upstream: SocketAddr) -> TestResult {
    let mut client = Client::connect(proxy).await?;

    // correlation-id: the upstream gets the ID, and the client gets it back.
    let reply = client.send(get("/plain")).await?;
    assert_eq!(reply.status, StatusCode::OK);
    let id = reply
        .header("kong-request-id")
        .expect("echoed ID")
        .to_owned();
    assert_eq!(reply.json()["headers"]["kong-request-id"], id.as_str());

    // cors: preflights are answered by the gateway; actual requests carry the headers.
    let preflight = client
        .send(
            get("/cors")
                .method("OPTIONS")
                .header("origin", "https://app.example")
                .header("access-control-request-method", "PUT"),
        )
        .await?;
    assert_eq!(preflight.status, StatusCode::OK);
    assert_eq!(
        preflight.header("access-control-allow-origin"),
        Some("https://app.example")
    );
    assert_eq!(
        preflight.header("access-control-allow-credentials"),
        Some("true")
    );
    assert!(
        preflight.json().is_null(),
        "the upstream never saw the preflight"
    );
    let actual = client
        .send(get("/cors").header("origin", "https://app.example"))
        .await?;
    assert_eq!(actual.status, StatusCode::OK);
    assert_eq!(
        actual.header("access-control-allow-origin"),
        Some("https://app.example")
    );
    assert_eq!(
        actual.header("access-control-expose-headers"),
        Some("x-exposed")
    );

    // cors on an error the upstream sent.
    let failed = client
        .send(
            get("/cors")
                .header("origin", "https://app.example")
                .header("x-want-status", "500"),
        )
        .await?;
    assert_eq!(failed.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        failed.header("access-control-allow-origin"),
        Some("https://app.example")
    );

    // cors on an error the gateway generated because the upstream refused the connection.
    let unreachable = client
        .send(get("/unreachable").header("origin", "https://app.example"))
        .await?;
    assert_eq!(unreachable.status, StatusCode::BAD_GATEWAY);
    assert_eq!(
        unreachable.header("access-control-allow-origin"),
        Some("https://app.example")
    );
    assert!(
        unreachable.json()["message"].is_string(),
        "Kong's error body"
    );

    // ip-restriction sees the socket peer, as no proxy is trusted here; cors (priority 2000)
    // still decorates the 403.
    let denied = client
        .send(get("/denied").header("origin", "https://app.example"))
        .await?;
    assert_eq!(denied.status, StatusCode::FORBIDDEN);
    assert_eq!(
        denied.json(),
        json!({"message": "IP address not allowed: 127.0.0.1"})
    );
    assert_eq!(
        denied.header("access-control-allow-origin"),
        Some("https://app.example")
    );

    // rate-limiting: one worker counts every request on this connection.
    for remaining in ["1", "0"] {
        let allowed = client.send(get("/limited")).await?;
        assert_eq!(allowed.status, StatusCode::OK);
        assert_eq!(
            allowed.header("x-ratelimit-remaining-hour"),
            Some(remaining)
        );
        assert_eq!(allowed.json()["method"], "GET", "the upstream answered");
    }
    let limited = client.send(get("/limited")).await?;
    assert_eq!(limited.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        limited.json(),
        json!({"message": "API rate limit exceeded"})
    );
    assert!(limited.header("retry-after").is_some());

    // request-transformer: the upstream gets the rewritten path, query, and headers.
    let transformed = client
        .send(get("/request/items?keep=1").header("x-secret", "token"))
        .await?;
    let seen = transformed.json();
    assert_eq!(seen["uri"], "/rewritten?keep=1&q=1");
    assert_eq!(seen["headers"]["x-added"], "yes");
    assert!(seen["headers"].get("x-secret").is_none());
    assert_eq!(seen["headers"]["host"], upstream.to_string());

    // response-transformer edits the streamed upstream response's head only.
    let edited = client.send(get("/response")).await?;
    assert_eq!(edited.header("x-added"), Some("yes"));
    let multi: Vec<_> = edited.headers.get_all("x-multi").iter().collect();
    assert_eq!(multi, ["a", "b"]);
    assert_eq!(edited.json()["uri"], "/response", "the body arrived intact");

    // request-size-limiting answers 417 to `Expect: 100-continue` before any body is sent.
    let reply = exchange_raw(
        proxy,
        "POST /size HTTP/1.1\r\nHost: gateway.test\r\nContent-Length: 10\r\nExpect: 100-continue\r\n\r\n",
    )
    .await?;
    assert!(reply.starts_with("HTTP/1.1 417"), "{reply}");
    assert!(
        reply.ends_with(r#"{"message":"Request size limit exceeded"}"#),
        "{reply}"
    );

    // An h2 client goes through the same plugins.
    let (mut h2, connection) = conn::http2::handshake(
        TokioExecutor::new(),
        TokioIo::new(TcpStream::connect(proxy).await?),
    )
    .await?;
    tokio::task::spawn_local(connection);
    let response = h2
        .send_request(
            Request::builder()
                .uri("http://gateway.test/cors")
                .header("origin", "https://app.example")
                .body(Empty::<Bytes>::new())?,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["access-control-allow-origin"],
        "https://app.example"
    );
    assert!(response.headers().contains_key("kong-request-id"));
    Ok(())
}

#[tokio::test]
async fn plugins_work_through_the_real_listener() -> TestResult {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            // A port nothing listens on: connections are refused.
            let dead = std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?;
            let config = ProxyConfig {
                proxy_addr: ([127, 0, 0, 1], 0).into(),
                admin_addr: None,
                ..ProxyConfig::default()
            };
            let gateway = Gateway::bind(&config).await?;
            let proxy = gateway.proxy_addr()?;
            let snapshot = snapshot(upstream.addr, dead)?;
            let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
            timeout(Duration::from_secs(10), async {
                tokio::try_join!(
                    async {
                        gateway
                            .serve(snapshot, Default::default(), None, async {
                                let _ = stopped.await;
                                Ok(())
                            })
                            .await?;
                        Ok::<(), Box<dyn Error>>(())
                    },
                    async {
                        let result = probe(proxy, upstream.addr).await;
                        let _ = stop.send(());
                        result
                    },
                )
            })
            .await??;
            Ok(())
        })
        .await
}

/// Routes `/office-web` (an HTTP/1.1 replica) and `/office.Rpc/` (an h2c gRPC replica),
/// each allowing only clients in `203.0.113.0/24`.
fn office_snapshot(web: SocketAddr, rpc: SocketAddr) -> Result<Snapshot, Box<dyn Error>> {
    let mut rows = SnapshotRows {
        revision: 1,
        signing_key: Some(crate::fixtures::signing_key_row()),
        ..Default::default()
    };
    for (service, url, prefix) in [
        ("web", format!("http://{web}/"), "/office-web"),
        ("rpc", format!("grpc://{rpc}/"), "/office.Rpc/"),
    ] {
        rows.services.push(services::Model {
            id: service.into(),
            name: service.into(),
            retries: 0,
            ..crate::fixtures::service()
        });
        rows.replicas.push(replicas::Model {
            readiness_path: None,
            service_id: service.into(),
            id: format!("{service}-replica"),
            ip: None,
            url,
            weight: 1,
            ..crate::fixtures::replica()
        });
        rows.routes.push(routes::Model {
            id: service.into(),
            service_id: service.into(),
            name: format!("office-{service}"),
            path_prefix: Some(prefix.into()),
            ..crate::fixtures::route()
        });
        rows.replica_groups.push(replica_groups::Model {
            id: format!("{service}-group"),
            service_id: service.into(),
            route_id: service.into(),
            name: service.into(),
            priority: 0,
        });
        rows.memberships.push(replica_group_memberships::Model {
            service_id: service.into(),
            replica_id: format!("{service}-replica"),
            replica_group_id: format!("{service}-group"),
        });
        rows.plugins.push(plugins::Model {
            id: format!("{service}-ip-restriction"),
            service_id: service.into(),
            route_id: None,
            name: "ip-restriction".into(),
            config: json!({"allow": ["203.0.113.0/24"]}),
            enabled: true,
        });
    }
    Ok(Snapshot::compile(rows)?)
}

/// An HTTP/1.1 request and an h2c gRPC call from `127.0.0.1`, both forwarding
/// `203.0.113.7`; their statuses.
async fn forwarded_from_loopback(proxy: SocketAddr) -> Result<[StatusCode; 2], Box<dyn Error>> {
    let mut client = Client::connect(proxy).await?;
    let web = client
        .send(get("/office-web").header("x-forwarded-for", "203.0.113.7"))
        .await?;
    let (mut h2, connection) = conn::http2::handshake(
        TokioExecutor::new(),
        TokioIo::new(TcpStream::connect(proxy).await?),
    )
    .await?;
    tokio::task::spawn_local(connection);
    let call = h2
        .send_request(
            Request::post("http://gateway.test/office.Rpc/Call")
                .header("content-type", "application/grpc")
                .header("te", "trailers")
                .header("x-want-trailers", "1")
                .header("x-forwarded-for", "203.0.113.7")
                .body(Empty::<Bytes>::new())?,
        )
        .await?;
    let rpc = call.status();
    if rpc == StatusCode::OK {
        let collected = call.into_body().collect().await?;
        assert_eq!(
            collected
                .trailers()
                .map(|trailers| trailers["grpc-status"].clone()),
            Some("0".parse()?),
            "the gRPC call reached its replica"
        );
    }
    Ok([web.status, rpc])
}

#[tokio::test]
async fn a_trusted_proxy_forwards_the_client_ip_through_the_real_listener() -> TestResult {
    LocalSet::new()
        .run_until(async {
            let web = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            let rpc = TestUpstream::start(Speaks::H2c, Duration::ZERO).await;
            for (list, expected) in [
                ("127.0.0.1", StatusCode::OK),
                // Nobody trusted: the client IP is the loopback peer, which is not allowed.
                ("", StatusCode::FORBIDDEN),
            ] {
                let config = ProxyConfig {
                    proxy_addr: ([127, 0, 0, 1], 0).into(),
                    admin_addr: None,
                    trusted_proxies: TrustedProxies::parse(list)?,
                    ..ProxyConfig::default()
                };
                let gateway = Gateway::bind(&config).await?;
                let proxy = gateway.proxy_addr()?;
                let snapshot = office_snapshot(web.addr, rpc.addr)?;
                let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
                let (_, statuses) = timeout(Duration::from_secs(10), async {
                    tokio::try_join!(
                        async {
                            gateway
                                .serve(snapshot, Default::default(), None, async {
                                    let _ = stopped.await;
                                    Ok(())
                                })
                                .await?;
                            Ok::<(), Box<dyn Error>>(())
                        },
                        async {
                            let result = forwarded_from_loopback(proxy).await;
                            let _ = stop.send(());
                            result
                        },
                    )
                })
                .await??;
                assert_eq!(statuses, [expected; 2], "trusting [{list}]");
            }
            Ok(())
        })
        .await
}
