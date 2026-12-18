//! Forwarding through the production schedule to a local upstream.

use super::testing::{Speaks, TestUpstream};
use crate::{
    pipeline::RequestPipeline,
    routing::{Router, Snapshot},
};
use http_body_util::BodyExt;
use hyper::{HeaderMap, Request, StatusCode, body::Bytes};
use serde_json::{Value, json};
use std::{net::SocketAddr, rc::Rc, sync::Arc, time::Duration};
use tokio::task::LocalSet;
use vanguard_postgres::{
    models::{plugins, replica_group_memberships, replica_groups, replicas, routes},
    routing::SnapshotRows,
};

pub(crate) struct Setup {
    pub url: String,
    /// The route's path prefix, `/r` by default.
    pub path_prefix: String,
    pub strip_path: bool,
    pub strip_prefix: Option<String>,
    pub preserve_host: bool,
    pub plugins: Vec<plugins::Model>,
    pub with_replica: bool,
    /// Connect, write, and read timeouts in milliseconds.
    pub timeouts: (i32, i32, i32),
    /// The replica's stored dial IP; the URL host stays the TLS verification name.
    pub ip: Option<ipnetwork::IpNetwork>,
    /// Trust for TLS replicas; the public roots only when `None`.
    pub upstream_tls: Option<std::sync::Arc<super::tls::UpstreamTls>>,
    /// The service's middleware chain.
    pub chain: Vec<String>,
    /// The route's own middleware chain, when it has one.
    pub route_chain: Option<Vec<String>>,
    /// Middleware provider services.
    pub providers: Vec<crate::middleware::testing::Provider>,
    /// Proxies whose `X-Forwarded-For` names the client; nobody by default.
    pub trusted_proxies: vanguard_config::TrustedProxies,
    /// The snapshot's active key row; the fixture key by default.
    pub signing_key: Option<vanguard_postgres::models::signing_keys::Model>,
    /// Named middleware the service itself provides (stored declarations), served by its
    /// replica in group `default`.
    pub provides: Vec<serde_json::Value>,
    /// More replicas in the route's group, as `(id, url)`, after `replica` at `url`.
    pub other_replicas: Vec<(String, String)>,
}

impl Setup {
    pub fn to(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            path_prefix: "/r".into(),
            strip_path: false,
            strip_prefix: None,
            preserve_host: false,
            plugins: Vec::new(),
            with_replica: true,
            timeouts: (60_000, 60_000, 60_000),
            ip: None,
            upstream_tls: None,
            chain: Vec::new(),
            route_chain: None,
            providers: Vec::new(),
            trusted_proxies: Default::default(),
            signing_key: Some(crate::fixtures::signing_key_row()),
            provides: Vec::new(),
            other_replicas: Vec::new(),
        }
    }

    /// The service's chain is `chain`, provided by `providers`.
    pub fn with_chain(
        self,
        chain: &[&str],
        providers: Vec<crate::middleware::testing::Provider>,
    ) -> Self {
        Self {
            chain: chain.iter().map(|name| (*name).to_owned()).collect(),
            providers,
            ..self
        }
    }

    pub fn gateway(self) -> Rc<RequestPipeline> {
        let mut rows = SnapshotRows {
            revision: 1,
            services: vec![vanguard_postgres::models::services::Model {
                connect_timeout_ms: self.timeouts.0,
                write_timeout_ms: self.timeouts.1,
                read_timeout_ms: self.timeouts.2,
                ..crate::fixtures::service()
            }],
            routes: vec![routes::Model {
                id: "r".into(),
                path_prefix: Some(self.path_prefix),
                strip_path: self.strip_path,
                strip_prefix: self.strip_prefix,
                preserve_host: self.preserve_host,
                ..crate::fixtures::route()
            }],
            plugins: self.plugins,
            current_versions: vec![crate::middleware::testing::version(
                "service",
                json!({
                    "middleware": self.chain,
                    "routes": [{"name": "route", "middleware": self.route_chain}],
                    "provided_middleware": self.provides,
                }),
            )],
            signing_key: self.signing_key,
            ..Default::default()
        };
        for provider in &self.providers {
            provider.add_to(&mut rows);
        }
        if self.with_replica {
            rows.replica_groups.push(replica_groups::Model {
                id: "g".into(),
                service_id: "service".into(),
                route_id: "r".into(),
                name: "g".into(),
                priority: 0,
            });
            rows.replicas.push(replicas::Model {
                readiness_path: None,
                service_id: "service".into(),
                id: "replica".into(),
                ip: self.ip,
                url: self.url,
                weight: 1,
                // Serves the middleware the service provides, if any.
                groups: vec!["default".into()],
                ..crate::fixtures::replica()
            });
            rows.memberships.push(replica_group_memberships::Model {
                service_id: "service".into(),
                replica_id: "replica".into(),
                replica_group_id: "g".into(),
            });
            for (id, url) in self.other_replicas {
                rows.replicas.push(replicas::Model {
                    readiness_path: None,
                    service_id: "service".into(),
                    id: id.clone(),
                    url,
                    weight: 1,
                    ..crate::fixtures::replica()
                });
                rows.memberships.push(replica_group_memberships::Model {
                    service_id: "service".into(),
                    replica_id: id,
                    replica_group_id: "g".into(),
                });
            }
        }
        let router = Router::new(Arc::new(Snapshot::compile(rows).unwrap()));
        if let Some(upstream_tls) = self.upstream_tls {
            router.replace_upstream_tls(upstream_tls);
        }
        Rc::new(
            RequestPipeline::new(router)
                .unwrap()
                .with_trusted_proxies(Arc::new(self.trusted_proxies)),
        )
    }
}

pub(crate) struct Reply {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Value,
}

pub(crate) async fn send(gateway: &Rc<RequestPipeline>, request: Request<Bytes>) -> Reply {
    send_from(gateway, request, crate::fixtures::client()).await
}

/// Like [`send`], from a chosen TCP peer and listener.
pub(crate) async fn send_from(
    gateway: &Rc<RequestPipeline>,
    request: Request<Bytes>,
    client: crate::pipeline::exchange::Client,
) -> Reply {
    let response = gateway.handle(request, client).await;
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    Reply {
        status,
        headers,
        body: serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    }
}

/// Consecutive failures the gateway's worker counts against `address`.
pub(crate) fn failures(gateway: &Rc<RequestPipeline>, address: SocketAddr) -> u8 {
    gateway
        .router()
        .world()
        .resource::<std::cell::RefCell<super::health::Health>>()
        .unwrap()
        .borrow()
        .failures(address)
}

pub(crate) fn get(path: &str) -> Request<Bytes> {
    Request::builder()
        .uri(path)
        .header("host", "client.example")
        .body(Bytes::new())
        .unwrap()
}

pub(crate) fn base(upstream: &TestUpstream, scheme: &str) -> String {
    format!("{scheme}://{}/base", upstream.addr)
}

#[tokio::test]
async fn forwards_method_path_query_and_body_untouched() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            let gateway = Setup::to(base(&upstream, "http")).gateway();
            let request = Request::builder()
                .method("POST")
                .uri("/r/items?a=1&b=two")
                .header("host", "client.example")
                .header("x-end-to-end", "kept")
                .body(Bytes::from_static(b"hello upstream"))
                .unwrap();
            let reply = send(&gateway, request).await;
            assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
            assert_eq!(reply.body["method"], "POST");
            assert_eq!(reply.body["uri"], "/base/r/items?a=1&b=two");
            assert_eq!(reply.body["version"], "HTTP/1.1");
            assert_eq!(reply.body["body_bytes"], 14);
            assert_eq!(reply.body["headers"]["host"], upstream.addr.to_string());
            assert_eq!(reply.body["headers"]["x-end-to-end"], "kept");
        })
        .await;
}

#[tokio::test]
async fn strip_path_removes_the_matched_prefix() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            let gateway = Setup {
                strip_path: true,
                ..Setup::to(base(&upstream, "http"))
            }
            .gateway();
            assert_eq!(
                send(&gateway, get("/r/items?x=1")).await.body["uri"],
                "/base/items?x=1"
            );
            assert_eq!(send(&gateway, get("/r")).await.body["uri"], "/base/");
        })
        .await;
}

#[tokio::test]
async fn preserve_host_forwards_the_client_host() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            let gateway = Setup {
                preserve_host: true,
                ..Setup::to(base(&upstream, "http"))
            }
            .gateway();
            let reply = send(&gateway, get("/r")).await;
            assert_eq!(reply.body["headers"]["host"], "client.example");
        })
        .await;
}

#[tokio::test]
async fn grpc_replicas_receive_h2c_with_the_replica_authority() {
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
            assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
            assert_eq!(reply.body["version"], "HTTP/2.0");
            assert_eq!(
                reply.body["uri"],
                format!("http://{}/r/orders.v1.Orders/Get", upstream.addr)
            );
            assert_eq!(reply.body["headers"]["te"], "trailers");
            assert_eq!(reply.body["body_bytes"], 5);
        })
        .await;
}

#[tokio::test]
async fn response_plugins_apply_to_upstream_responses() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            let gateway = Setup {
                plugins: vec![plugins::Model {
                    id: "p".into(),
                    service_id: "service".into(),
                    route_id: None,
                    name: "correlation-id".into(),
                    config: json!({"echo_downstream": true}),
                    enabled: true,
                }],
                ..Setup::to(base(&upstream, "http"))
            }
            .gateway();
            let reply = send(&gateway, get("/r")).await;
            assert_eq!(reply.status, StatusCode::OK);
            let sent = reply.body["headers"]["kong-request-id"].as_str().unwrap();
            assert_eq!(reply.headers["kong-request-id"], sent);
        })
        .await;
}

#[tokio::test]
async fn a_route_without_replicas_answers_503() {
    LocalSet::new()
        .run_until(async {
            let gateway = Setup {
                with_replica: false,
                ..Setup::to("http://127.0.0.1:9/")
            }
            .gateway();
            assert_eq!(
                send(&gateway, get("/r")).await.status,
                StatusCode::SERVICE_UNAVAILABLE
            );
        })
        .await;
}

#[tokio::test]
async fn a_refused_connection_answers_kongs_502() {
    LocalSet::new()
        .run_until(async {
            let closed: SocketAddr = {
                let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
                listener.local_addr().unwrap()
            };
            let gateway = Setup::to(format!("http://{closed}/")).gateway();
            let reply = send(&gateway, get("/r")).await;
            assert_eq!(reply.status, StatusCode::BAD_GATEWAY);
            assert_eq!(
                reply.body,
                json!({"message": "An invalid response was received from the upstream server"})
            );
        })
        .await;
}

#[tokio::test]
async fn grpc_trailers_reach_the_client_unchanged() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::H2c, Duration::ZERO).await;
            let gateway = Setup::to(format!("grpc://{}/", upstream.addr)).gateway();
            let request = Request::builder()
                .method("POST")
                .uri("/r/orders.v1.Orders/Get")
                .header("content-type", "application/grpc")
                .header("te", "trailers")
                .header("x-want-trailers", "1")
                .body(Bytes::new())
                .unwrap();
            let response = gateway.handle(request, crate::fixtures::client()).await;
            assert_eq!(response.status(), StatusCode::OK);
            let collected = response.into_body().collect().await.unwrap();
            let trailers = collected
                .trailers()
                .expect("trailers reached the client")
                .clone();
            assert_eq!(trailers["grpc-status"], "0");
            assert_eq!(trailers["grpc-message"], "done");
        })
        .await;
}

mod timeouts {
    use super::*;
    use std::time::Instant;

    fn timing_out() -> Value {
        json!({"message": "The upstream server is timing out"})
    }

    #[tokio::test]
    async fn a_slow_response_head_answers_kongs_504() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::from_millis(400)).await;
                let gateway = Setup {
                    timeouts: (1_000, 1_000, 100),
                    ..Setup::to(base(&upstream, "http"))
                }
                .gateway();
                let started = Instant::now();
                let reply = send(&gateway, get("/r")).await;
                assert_eq!(reply.status, StatusCode::GATEWAY_TIMEOUT);
                assert_eq!(reply.body, timing_out());
                assert!(started.elapsed() < Duration::from_millis(350));
            })
            .await;
    }

    #[tokio::test]
    async fn an_upstream_that_stalls_mid_body_resets_the_stream() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = Setup {
                    timeouts: (1_000, 1_000, 100),
                    ..Setup::to(base(&upstream, "http"))
                }
                .gateway();
                let request = Request::builder()
                    .uri("/r")
                    .header("x-stall-ms", "600")
                    .body(Bytes::new())
                    .unwrap();
                let response = gateway.handle(request, crate::fixtures::client()).await;
                assert_eq!(response.status(), StatusCode::OK);
                let started = Instant::now();
                let collected = response.into_body().collect().await;
                assert!(collected.is_err(), "a stalled body completed");
                assert!(started.elapsed() < Duration::from_millis(500));
            })
            .await;
    }

    #[tokio::test]
    async fn a_slow_client_does_not_count_as_an_upstream_stall() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = Setup {
                    timeouts: (1_000, 1_000, 100),
                    ..Setup::to(base(&upstream, "http"))
                }
                .gateway();
                let response = gateway.handle(get("/r"), crate::fixtures::client()).await;
                // The client waits longer than the read timeout before reading the body.
                tokio::time::sleep(Duration::from_millis(250)).await;
                assert!(response.into_body().collect().await.is_ok());
            })
            .await;
    }

    #[tokio::test]
    async fn an_upstream_that_stops_reading_the_request_answers_504() {
        LocalSet::new()
            .run_until(async {
                // Accepts connections but never reads, so the request body backs up.
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                tokio::task::spawn_local(async move {
                    let mut held = Vec::new();
                    while let Ok((stream, _)) = listener.accept().await {
                        held.push(stream);
                    }
                });
                let gateway = Setup {
                    timeouts: (1_000, 150, 60_000),
                    ..Setup::to(format!("http://{addr}/"))
                }
                .gateway();
                let request = Request::builder()
                    .method("POST")
                    .uri("/r")
                    .body(Bytes::from(vec![b'x'; 32 * 1024 * 1024]))
                    .unwrap();
                let started = Instant::now();
                let reply = send(&gateway, request).await;
                assert_eq!(reply.status, StatusCode::GATEWAY_TIMEOUT);
                assert_eq!(reply.body, timing_out());
                assert!(started.elapsed() < Duration::from_secs(2));
            })
            .await;
    }
}

mod retries {
    use super::*;

    #[tokio::test]
    async fn a_failing_replica_stops_receiving_requests_after_three_failures() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = gateway(
                    &[
                        (format!("http://{}/", closed_port()), 0),
                        (format!("http://{}/", upstream.addr), 0),
                    ],
                    0,
                );
                let mut statuses = Vec::new();
                for _ in 0..10 {
                    statuses.push(send(&gateway, get("/r")).await.status.as_u16());
                }
                assert_eq!(statuses, [502, 200, 502, 200, 502, 200, 200, 200, 200, 200]);
            })
            .await;
    }

    fn closed_port() -> SocketAddr {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap()
    }

    /// Route `/r` with replicas `(url, group priority)`, each in a group per priority.
    fn gateway(replicas_by_priority: &[(String, i32)], retries: i16) -> Rc<RequestPipeline> {
        let mut rows = SnapshotRows {
            revision: 1,
            services: vec![vanguard_postgres::models::services::Model {
                retries,
                connect_timeout_ms: 500,
                ..crate::fixtures::service()
            }],
            routes: vec![routes::Model {
                id: "r".into(),
                path_prefix: Some("/r".into()),
                ..crate::fixtures::route()
            }],
            signing_key: Some(crate::fixtures::signing_key_row()),
            ..Default::default()
        };
        for (index, (url, priority)) in replicas_by_priority.iter().enumerate() {
            let group = format!("g{priority}");
            if !rows.replica_groups.iter().any(|g| g.id == group) {
                rows.replica_groups.push(replica_groups::Model {
                    id: group.clone(),
                    service_id: "service".into(),
                    route_id: "r".into(),
                    name: group.clone(),
                    priority: *priority,
                });
            }
            let id = format!("replica-{index}");
            rows.replicas.push(replicas::Model {
                readiness_path: None,
                service_id: "service".into(),
                id: id.clone(),
                ip: None,
                url: url.clone(),
                weight: 1,
                ..crate::fixtures::replica()
            });
            rows.memberships.push(replica_group_memberships::Model {
                service_id: "service".into(),
                replica_id: id,
                replica_group_id: group,
            });
        }
        let router = Router::new(Arc::new(Snapshot::compile(rows).unwrap()));
        Rc::new(RequestPipeline::new(router).unwrap())
    }

    #[tokio::test]
    async fn a_refused_replica_falls_over_to_another_in_the_same_tier() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                // The refusing replica sorts first, so the first pick dials it.
                let gateway = gateway(
                    &[
                        (format!("http://{}/", closed_port()), 0),
                        (format!("http://{}/", upstream.addr), 0),
                    ],
                    5,
                );
                for _ in 0..4 {
                    assert_eq!(send(&gateway, get("/r")).await.status, StatusCode::OK);
                }
                assert_eq!(upstream.observed.requests.get(), 4);
            })
            .await;
    }

    #[tokio::test]
    async fn a_retried_forward_is_signed_once_for_the_replica_that_connected() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                // The refusing replica sorts first, so the first pick dials it.
                let gateway = gateway(
                    &[
                        (format!("http://{}/", closed_port()), 0),
                        (format!("http://{}/", upstream.addr), 0),
                    ],
                    5,
                );
                let reply = send(&gateway, get("/r")).await;
                assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
                assert_eq!(upstream.observed.requests.get(), 1);
                // Only the replica that accepted got a hello, naming itself.
                let hellos = upstream.observed.hellos.borrow();
                assert_eq!(hellos.len(), 1);
                assert_eq!(hellos[0].replica, "replica-1");
            })
            .await;
    }

    #[tokio::test]
    async fn a_refused_tier_falls_over_to_a_lower_tier() {
        LocalSet::new()
            .run_until(async {
                let backup = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = gateway(
                    &[
                        (format!("http://{}/", closed_port()), 10),
                        (format!("http://{}/", backup.addr), 0),
                    ],
                    5,
                );
                assert_eq!(send(&gateway, get("/r")).await.status, StatusCode::OK);
                assert_eq!(backup.observed.requests.get(), 1);
            })
            .await;
    }

    #[tokio::test]
    async fn zero_retries_or_no_candidates_left_answers_502() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let no_retries = gateway(
                    &[
                        (format!("http://{}/", closed_port()), 0),
                        (format!("http://{}/", upstream.addr), 0),
                    ],
                    0,
                );
                assert_eq!(
                    send(&no_retries, get("/r")).await.status,
                    StatusCode::BAD_GATEWAY
                );

                let all_refuse = gateway(
                    &[
                        (format!("http://{}/", closed_port()), 0),
                        (format!("http://{}/", closed_port()), 0),
                    ],
                    5,
                );
                assert_eq!(
                    send(&all_refuse, get("/r")).await.status,
                    StatusCode::BAD_GATEWAY
                );
            })
            .await;
    }

    #[tokio::test]
    async fn a_reused_connection_that_closes_mid_request_is_not_retried() {
        LocalSet::new()
            .run_until(async {
                // Answers the first request on a connection, then reads the second and
                // closes without answering it.
                let (addr, requests) =
                    super::super::testing::closing_after_first_answer("{}").await;
                let backup = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = gateway(
                    &[
                        (format!("http://{addr}/"), 10),
                        (format!("http://{}/", backup.addr), 0),
                    ],
                    5,
                );
                assert_eq!(send(&gateway, get("/r")).await.status, StatusCode::OK);
                // The pooled connection carries the second request, which the replica read.
                assert_eq!(
                    send(&gateway, get("/r")).await.status,
                    StatusCode::BAD_GATEWAY
                );
                assert_eq!(requests.get(), 2);
                assert_eq!(
                    backup.observed.requests.get(),
                    0,
                    "the request was replayed"
                );
            })
            .await;
    }

    #[tokio::test]
    async fn a_refused_hello_is_retried_on_another_replica_with_its_own_hello() {
        LocalSet::new()
            .run_until(async {
                let (refusing, accepted) = super::super::testing::refusing_hellos().await;
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                // The refusing replica sorts first, so the first pick dials it.
                let gateway = gateway(
                    &[
                        (format!("http://{refusing}/"), 0),
                        (format!("http://{}/", upstream.addr), 0),
                    ],
                    5,
                );
                let reply = send(&gateway, get("/r")).await;
                assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
                assert_eq!(accepted.get(), 1);
                assert_eq!(upstream.observed.requests.get(), 1);
                let hellos = upstream.observed.hellos.borrow();
                assert_eq!(hellos.len(), 1);
                assert_eq!(hellos[0].replica, "replica-1");
            })
            .await;
    }

    #[tokio::test]
    async fn a_request_with_a_body_is_replayed_after_a_refused_hello() {
        LocalSet::new()
            .run_until(async {
                let (refusing, _) = super::super::testing::refusing_hellos().await;
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = gateway(
                    &[
                        (format!("http://{refusing}/"), 0),
                        (format!("http://{}/", upstream.addr), 0),
                    ],
                    5,
                );
                let request = Request::builder()
                    .method("POST")
                    .uri("/r")
                    .header("host", "client.example")
                    .body(Bytes::from_static(b"twelve bytes"))
                    .unwrap();
                let reply = send(&gateway, request).await;
                assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
                assert_eq!(reply.body["method"], "POST");
                assert_eq!(reply.body["body_bytes"], 12);
            })
            .await;
    }

    #[tokio::test]
    async fn a_replica_that_refuses_hellos_is_marked_unhealthy() {
        LocalSet::new()
            .run_until(async {
                let (refusing, accepted) = super::super::testing::refusing_hellos().await;
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = gateway(
                    &[
                        (format!("http://{refusing}/"), 0),
                        (format!("http://{}/", upstream.addr), 0),
                    ],
                    5,
                );
                for _ in 0..10 {
                    assert_eq!(send(&gateway, get("/r")).await.status, StatusCode::OK);
                }
                // Three refusals in a row, like three connect failures, take it out.
                assert_eq!(accepted.get(), 3);
                assert_eq!(upstream.observed.requests.get(), 10);
            })
            .await;
    }

    #[tokio::test]
    async fn a_refused_hello_without_retries_answers_502() {
        LocalSet::new()
            .run_until(async {
                let (refusing, _) = super::super::testing::refusing_hellos().await;
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = gateway(
                    &[
                        (format!("http://{refusing}/"), 0),
                        (format!("http://{}/", upstream.addr), 0),
                    ],
                    0,
                );
                assert_eq!(
                    send(&gateway, get("/r")).await.status,
                    StatusCode::BAD_GATEWAY
                );
                assert_eq!(upstream.observed.requests.get(), 0);
            })
            .await;
    }

    #[tokio::test]
    async fn a_refused_hello_on_an_h2c_replica_is_retried() {
        LocalSet::new()
            .run_until(async {
                let (refusing, accepted) = super::super::testing::refusing_hellos().await;
                let upstream = TestUpstream::start(Speaks::H2c, Duration::ZERO).await;
                let gateway = gateway(
                    &[
                        (format!("grpc://{refusing}/"), 0),
                        (format!("grpc://{}/", upstream.addr), 0),
                    ],
                    5,
                );
                let reply = send(&gateway, get("/r")).await;
                assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
                assert_eq!(accepted.get(), 1);
                assert_eq!(upstream.observed.requests.get(), 1);
            })
            .await;
    }

    fn post(path: &str) -> Request<Bytes> {
        Request::builder()
            .method("POST")
            .uri(path)
            .header("host", "client.example")
            .body(Bytes::from_static(b"charge the card"))
            .unwrap()
    }

    #[tokio::test]
    async fn a_new_connection_closed_after_the_request_was_read_is_not_replayed() {
        LocalSet::new()
            .run_until(async {
                // Reads each request whole, then closes without answering: the app acted
                // on it and failed. Its tier comes first, so every pick dials it.
                let (failing, requests) =
                    super::super::testing::failing_after_reading(Speaks::Http1).await;
                let backup = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = gateway(
                    &[
                        (format!("http://{failing}/"), 10),
                        (format!("http://{}/", backup.addr), 0),
                    ],
                    5,
                );
                for attempt in 1..=4 {
                    let reply = send(&gateway, post("/r")).await;
                    assert_eq!(reply.status, StatusCode::BAD_GATEWAY, "{}", reply.body);
                    assert_eq!(requests.get(), attempt, "each request was read once");
                }
                assert_eq!(backup.observed.requests.get(), 0, "a request was replayed");
                assert_eq!(
                    failures(&gateway, failing),
                    0,
                    "a replica that read the request was charged"
                );
            })
            .await;
    }

    #[tokio::test]
    async fn calls_that_share_a_new_h2c_connection_the_replica_refuses_are_all_retried() {
        LocalSet::new()
            .run_until(async {
                // Refuses 200 ms after the hello, so calls started meanwhile multiplex on
                // the one new connection. Its tier comes first.
                let (refusing, _) =
                    super::super::testing::refusing_hellos_after(Duration::from_millis(200)).await;
                let upstream = TestUpstream::start(Speaks::H2c, Duration::ZERO).await;
                let gateway = gateway(
                    &[
                        (format!("grpc://{refusing}/"), 10),
                        (format!("grpc://{}/", upstream.addr), 0),
                    ],
                    5,
                );
                let calls: Vec<_> = (0..20u64)
                    .map(|index| {
                        let gateway = Rc::clone(&gateway);
                        tokio::task::spawn_local(async move {
                            tokio::time::sleep(Duration::from_millis(index * 5)).await;
                            let reply = send(&gateway, get("/r")).await;
                            (reply.status, reply.body)
                        })
                    })
                    .collect();
                for (index, call) in calls.into_iter().enumerate() {
                    let (status, body) = call.await.unwrap();
                    assert_eq!(status, StatusCode::OK, "call {index}: {body}");
                }
                assert_eq!(upstream.observed.requests.get(), 20);
            })
            .await;
    }

    #[tokio::test]
    async fn a_refusal_is_retried_and_counted_against_the_replica() {
        LocalSet::new()
            .run_until(async {
                let (refusing, accepted) = super::super::testing::refusing_hellos().await;
                let backup = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = gateway(
                    &[
                        (format!("http://{refusing}/"), 10),
                        (format!("http://{}/", backup.addr), 0),
                    ],
                    5,
                );
                let reply = send(&gateway, post("/r")).await;
                assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
                assert_eq!(reply.body["body_bytes"], 15, "the body was replayed");
                assert_eq!(accepted.get(), 1);
                assert_eq!(failures(&gateway, refusing), 1);
            })
            .await;
    }
}

mod verification {
    use super::*;
    use crate::{pipeline::exchange::Client, routing::Listener, upstream::health};
    use vanguard_postgres::models::{caller_group_networks, services};

    /// Builds a snapshot one row at a time; every replica belongs to service `service`.
    struct Topology {
        rows: SnapshotRows,
    }

    impl Topology {
        fn new() -> Self {
            Self {
                rows: SnapshotRows {
                    revision: 1,
                    services: vec![services::Model {
                        retries: 0,
                        connect_timeout_ms: 500,
                        ..crate::fixtures::service()
                    }],
                    signing_key: Some(crate::fixtures::signing_key_row()),
                    ..Default::default()
                },
            }
        }

        fn route(mut self, id: &str, caller_group: Option<&str>) -> Self {
            self.rows.routes.push(routes::Model {
                id: id.into(),
                name: id.into(),
                path_prefix: Some("/orders".into()),
                caller_group_id: caller_group.map(Into::into),
                priority: i32::from(caller_group.is_some()),
                ..crate::fixtures::route()
            });
            self
        }

        fn network(mut self, caller_group: &str, cidr: &str) -> Self {
            self.rows.networks.push(caller_group_networks::Model {
                network: cidr.parse().unwrap(),
                caller_group_id: caller_group.into(),
            });
            self
        }

        fn group(mut self, id: &str, route: &str, priority: i32) -> Self {
            self.rows.replica_groups.push(replica_groups::Model {
                id: id.into(),
                service_id: "service".into(),
                route_id: route.into(),
                name: id.into(),
                priority,
            });
            self
        }

        fn replica(mut self, id: &str, address: SocketAddr, weight: i32, group: &str) -> Self {
            self.rows.replicas.push(replicas::Model {
                readiness_path: None,
                service_id: "service".into(),
                id: id.into(),
                ip: None,
                url: format!("http://{address}/"),
                weight,
                ..crate::fixtures::replica()
            });
            self.rows
                .memberships
                .push(replica_group_memberships::Model {
                    service_id: "service".into(),
                    replica_id: id.into(),
                    replica_group_id: group.into(),
                });
            self
        }

        fn gateway(self) -> Rc<RequestPipeline> {
            let router = Router::new(Arc::new(Snapshot::compile(self.rows).unwrap()));
            Rc::new(RequestPipeline::new(router).unwrap())
        }
    }

    fn closed_port() -> SocketAddr {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap()
    }

    async fn status_from(gateway: &Rc<RequestPipeline>, peer: &str) -> StatusCode {
        let client = Client {
            peer: peer.parse().unwrap(),
            listener: Listener::Proxy,
        };
        let response = gateway.handle(get("/orders"), client).await;
        let status = response.status();
        response.into_body().collect().await.unwrap();
        status
    }

    #[tokio::test]
    async fn two_caller_groups_reach_their_own_replica_groups() {
        LocalSet::new()
            .run_until(async {
                let office = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let partners = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = Topology::new()
                    .network("office", "10.0.0.0/8")
                    .network("partners", "198.51.100.0/24")
                    .route("office-route", Some("office"))
                    .route("partner-route", Some("partners"))
                    .group("office-replicas", "office-route", 0)
                    .group("partner-replicas", "partner-route", 0)
                    .replica("o1", office.addr, 1, "office-replicas")
                    .replica("p1", partners.addr, 1, "partner-replicas")
                    .gateway();
                for _ in 0..3 {
                    assert_eq!(status_from(&gateway, "10.1.2.3").await, StatusCode::OK);
                }
                assert_eq!(status_from(&gateway, "198.51.100.7").await, StatusCode::OK);
                assert_eq!(office.observed.requests.get(), 3);
                assert_eq!(partners.observed.requests.get(), 1);
                // An address in neither group matches no route (both routes need a group).
                assert_eq!(
                    status_from(&gateway, "203.0.113.9").await,
                    StatusCode::NOT_FOUND
                );
            })
            .await;
    }

    #[tokio::test]
    async fn equal_priority_replicas_share_traffic_by_weight() {
        LocalSet::new()
            .run_until(async {
                let light = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let heavy = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = Topology::new()
                    .route("r", None)
                    .group("a", "r", 0)
                    .group("b", "r", 0)
                    .replica("light", light.addr, 1, "a")
                    .replica("heavy", heavy.addr, 3, "b")
                    .gateway();
                for _ in 0..40 {
                    assert_eq!(status_from(&gateway, "192.0.2.1").await, StatusCode::OK);
                }
                assert_eq!(light.observed.requests.get(), 10);
                assert_eq!(heavy.observed.requests.get(), 30);
            })
            .await;
    }

    #[tokio::test]
    async fn traffic_falls_back_to_the_backup_tier_and_returns_after_recovery() {
        LocalSet::new()
            .run_until(async {
                let primary_addr = closed_port();
                let backup = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = Topology::new()
                    .route("r", None)
                    .group("primary", "r", 10)
                    .group("backup", "r", 0)
                    .replica("p", primary_addr, 1, "primary")
                    .replica("b", backup.addr, 1, "backup")
                    .gateway();

                // Zero retries: the first three requests fail on the primary, then it is
                // unhealthy and the backup tier takes over.
                let mut statuses = Vec::new();
                for _ in 0..5 {
                    statuses.push(status_from(&gateway, "192.0.2.1").await.as_u16());
                }
                assert_eq!(statuses, [502, 502, 502, 200, 200]);

                // The primary comes back; two successful probes restore it.
                let primary = tokio::net::TcpListener::bind(primary_addr).await.unwrap();
                let accepted = Rc::new(std::cell::Cell::new(0));
                let counted = Rc::clone(&accepted);
                tokio::task::spawn_local(async move {
                    while let Ok((mut stream, _)) = primary.accept().await {
                        counted.set(counted.get() + 1);
                        let service = hyper::service::service_fn(|_| async {
                            Ok::<_, std::convert::Infallible>(hyper::Response::new(
                                http_body_util::Full::new(Bytes::from_static(b"primary")),
                            ))
                        });
                        tokio::task::spawn_local(async move {
                            // Health probes connect and close without a hello.
                            if crate::hello::testing::try_read_hello(&mut stream)
                                .await
                                .is_none()
                            {
                                return;
                            }
                            let _ = hyper::server::conn::http1::Builder::new()
                                .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                                .await;
                        });
                    }
                });
                let world = gateway.router().world();
                let health = world
                    .resource::<std::cell::RefCell<health::Health>>()
                    .unwrap();
                health::probe(&health).await;
                health::probe(&health).await;
                let before = backup.observed.requests.get();
                assert_eq!(status_from(&gateway, "192.0.2.1").await, StatusCode::OK);
                assert_eq!(backup.observed.requests.get(), before, "backup still used");
                assert!(accepted.get() >= 1);
            })
            .await;
    }

    #[tokio::test]
    async fn every_tier_unavailable_answers_503() {
        LocalSet::new()
            .run_until(async {
                let gateway = Topology::new()
                    .route("r", None)
                    .group("primary", "r", 10)
                    .group("backup", "r", 0)
                    .replica("p", closed_port(), 1, "primary")
                    .replica("b", closed_port(), 1, "backup")
                    .gateway();
                let mut statuses = Vec::new();
                for _ in 0..8 {
                    statuses.push(status_from(&gateway, "192.0.2.1").await.as_u16());
                }
                // Each address fails three times (502), then no healthy replica is left.
                assert_eq!(statuses, [502, 502, 502, 502, 502, 502, 503, 503]);
            })
            .await;
    }
}

/// Hero 1.5.2 `GatewayRouteExpression` shapes, mapped to Vanguard route fields.
mod hero_shapes {
    use super::*;

    async fn forwarded_path(
        route: routes::Model,
        scheme: &str,
        speaks: Speaks,
        path: &str,
    ) -> String {
        let upstream = TestUpstream::start(speaks, Duration::ZERO).await;
        let rows = SnapshotRows {
            revision: 1,
            services: vec![crate::fixtures::service()],
            routes: vec![routes::Model {
                id: "r".into(),
                ..route
            }],
            replica_groups: vec![replica_groups::Model {
                id: "g".into(),
                service_id: "service".into(),
                route_id: "r".into(),
                name: "g".into(),
                priority: 0,
            }],
            replicas: vec![replicas::Model {
                readiness_path: None,
                service_id: "service".into(),
                id: "replica".into(),
                ip: None,
                url: format!("{scheme}://{}/", upstream.addr),
                weight: 1,
                ..crate::fixtures::replica()
            }],
            memberships: vec![replica_group_memberships::Model {
                service_id: "service".into(),
                replica_id: "replica".into(),
                replica_group_id: "g".into(),
            }],
            signing_key: Some(crate::fixtures::signing_key_row()),
            ..Default::default()
        };
        let gateway = Rc::new(
            RequestPipeline::new(Router::new(Arc::new(Snapshot::compile(rows).unwrap()))).unwrap(),
        );
        let reply = send(&gateway, get(path)).await;
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
        let uri = reply.body["uri"].as_str().unwrap();
        // h2c upstreams see an absolute URI; compare paths.
        uri.parse::<hyper::Uri>()
            .unwrap()
            .path_and_query()
            .unwrap()
            .to_string()
    }

    #[tokio::test]
    async fn start_with_keeps_or_strips_the_literal_prefix() {
        LocalSet::new()
            .run_until(async {
                // GatewayRouteExpression::start_with("/orders"), strip_path(false)
                let kept = routes::Model {
                    path_prefix: Some("/orders".into()),
                    ..crate::fixtures::route()
                };
                assert_eq!(
                    forwarded_path(kept, "http", Speaks::Http1, "/orders/7?expand=1").await,
                    "/orders/7?expand=1"
                );
                // GatewayRouteExpression::start_with("/public"), strip_path(true)
                let stripped = routes::Model {
                    path_prefix: Some("/public".into()),
                    strip_path: true,
                    ..crate::fixtures::route()
                };
                assert_eq!(
                    forwarded_path(stripped, "http", Speaks::Http1, "/public/items").await,
                    "/items"
                );
            })
            .await;
    }

    #[tokio::test]
    async fn proto_namespace_forwards_the_grpc_path_unchanged() {
        LocalSet::new()
            .run_until(async {
                // GatewayRouteExpression::proto_namespace("orders.v1")
                let route = routes::Model {
                    path_prefix: Some("/orders.v1".into()),
                    ..crate::fixtures::route()
                };
                assert_eq!(
                    forwarded_path(route, "grpc", Speaks::H2c, "/orders.v1.Orders/Get").await,
                    "/orders.v1.Orders/Get"
                );
            })
            .await;
    }

    #[tokio::test]
    async fn proto_namespace_capture_strips_only_the_public_prefix() {
        LocalSet::new()
            .run_until(async {
                // GatewayRouteExpression::proto_namespace_capture("api", "orders.v1.Orders"),
                // strip_path(true): Kong strips the part before the capture group.
                let route = routes::Model {
                    path_prefix: Some("/api/orders.v1.Orders/".into()),
                    strip_prefix: Some("/api".into()),
                    ..crate::fixtures::route()
                };
                assert_eq!(
                    forwarded_path(route, "grpc", Speaks::H2c, "/api/orders.v1.Orders/Get").await,
                    "/orders.v1.Orders/Get"
                );
            })
            .await;
    }
}

/// The reserved path `/_vanguard/` on the final upstream path: every bypass answers the
/// unmatched-route `404` and leaves the replica untouched.
mod reserved_path {
    use super::*;

    fn not_found() -> Value {
        json!({"message": "no Route matched with those values"})
    }

    /// A catch-all `/` route to `<upstream><base>`, with `setup` applied.
    async fn refused(setup: impl FnOnce(Setup) -> Setup, base: &str, request: Request<Bytes>) {
        let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
        let gateway = setup(Setup {
            path_prefix: "/".into(),
            ..Setup::to(format!("http://{}{base}", upstream.addr))
        })
        .gateway();
        let uri = request.uri().clone();
        let reply = send(&gateway, request).await;
        assert_eq!(reply.status, StatusCode::NOT_FOUND, "{uri}: {}", reply.body);
        assert_eq!(reply.body, not_found(), "{uri}");
        assert_eq!(
            upstream.observed.requests.get(),
            0,
            "{uri} reached the replica"
        );
    }

    fn unchanged(setup: Setup) -> Setup {
        setup
    }

    #[tokio::test]
    async fn the_reserved_path_is_refused_without_dialing_a_replica() {
        LocalSet::new()
            .run_until(async {
                // A replica that is down: dialing it would answer 502.
                let down = std::net::TcpListener::bind("127.0.0.1:0")
                    .unwrap()
                    .local_addr()
                    .unwrap();
                // A replica that counts the connections it is dialed with.
                let (counting, accepted) = super::super::testing::refusing_hellos().await;
                for url in [format!("http://{down}/"), format!("http://{counting}/")] {
                    let gateway = Setup {
                        path_prefix: "/".into(),
                        ..Setup::to(url.clone())
                    }
                    .gateway();
                    let reply = send(&gateway, get("/_vanguard/middleware/auth")).await;
                    assert_eq!(reply.status, StatusCode::NOT_FOUND, "{url}: {}", reply.body);
                    assert_eq!(reply.body, not_found(), "{url}");
                }
                assert_eq!(accepted.get(), 0, "a replica was dialed");
            })
            .await;
    }

    #[tokio::test]
    async fn a_catch_all_route_never_forwards_the_reserved_path() {
        LocalSet::new()
            .run_until(async {
                refused(unchanged, "/", get("/_vanguard/middleware/auth")).await;
                refused(unchanged, "/", get("/_vanguard/")).await;
            })
            .await;
    }

    #[tokio::test]
    async fn stripping_cannot_uncover_the_reserved_path() {
        LocalSet::new()
            .run_until(async {
                let strip_path = |setup: Setup| Setup {
                    path_prefix: "/api".into(),
                    strip_path: true,
                    ..setup
                };
                refused(strip_path, "/", get("/api/_vanguard/middleware/auth")).await;
                let strip_prefix = |setup: Setup| Setup {
                    path_prefix: "/api/_vanguard".into(),
                    strip_prefix: Some("/api".into()),
                    ..setup
                };
                refused(strip_prefix, "/", get("/api/_vanguard/middleware/auth")).await;
            })
            .await;
    }

    #[tokio::test]
    async fn encodings_dot_segments_and_repeated_slashes_are_normalized() {
        LocalSet::new()
            .run_until(async {
                for path in [
                    "/%5Fvanguard/middleware/auth",
                    "/_vanguard%2Fmiddleware%2Fauth",
                    "/public/../_vanguard/middleware/auth",
                    "/public/%2E%2E/_vanguard/middleware/auth",
                    "//_vanguard//middleware/auth",
                ] {
                    refused(unchanged, "/", get(path)).await;
                }
            })
            .await;
    }

    #[tokio::test]
    async fn a_request_transformer_rewrite_cannot_reach_the_reserved_path() {
        LocalSet::new()
            .run_until(async {
                let rewrite = |setup: Setup| Setup {
                    plugins: vec![plugins::Model {
                        id: "transformer".into(),
                        service_id: "service".into(),
                        route_id: Some("r".into()),
                        name: "request-transformer".into(),
                        config: json!({"replace": {"uri": "/_vanguard/middleware/auth"}}),
                        enabled: true,
                    }],
                    ..setup
                };
                refused(rewrite, "/", get("/orders")).await;
            })
            .await;
    }

    #[tokio::test]
    async fn the_reserved_path_after_the_replica_base_path_is_refused() {
        LocalSet::new()
            .run_until(async {
                // The final path is `/app/_vanguard/middleware/auth`, where a provider
                // replica at base path `/app` serves its callbacks.
                refused(unchanged, "/app", get("/_vanguard/middleware/auth")).await;
            })
            .await;
    }

    #[tokio::test]
    async fn a_websocket_upgrade_to_the_reserved_path_is_refused() {
        LocalSet::new()
            .run_until(async {
                let upgrade = Request::builder()
                    .uri("/_vanguard/middleware/auth")
                    .header("host", "client.example")
                    .header("connection", "upgrade")
                    .header("upgrade", "websocket")
                    .header("sec-websocket-version", "13")
                    .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
                    .body(Bytes::new())
                    .unwrap();
                refused(unchanged, "/", upgrade).await;
            })
            .await;
    }

    #[tokio::test]
    async fn a_lookalike_path_is_forwarded() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = Setup {
                    path_prefix: "/".into(),
                    ..Setup::to(format!("http://{}/", upstream.addr))
                }
                .gateway();
                for path in ["/_vanguardian/x", "/_vanguard"] {
                    let reply = send(&gateway, get(path)).await;
                    assert_eq!(reply.status, StatusCode::OK, "{path}");
                    assert_eq!(reply.body["uri"], path);
                }
            })
            .await;
    }

    #[tokio::test]
    async fn a_refused_path_is_not_retried_and_leaves_health_alone() {
        LocalSet::new()
            .run_until(async {
                let first = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let second = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let mut rows = SnapshotRows {
                    revision: 1,
                    services: vec![vanguard_postgres::models::services::Model {
                        retries: 5,
                        ..crate::fixtures::service()
                    }],
                    routes: vec![routes::Model {
                        id: "r".into(),
                        path_prefix: Some("/".into()),
                        ..crate::fixtures::route()
                    }],
                    replica_groups: vec![replica_groups::Model {
                        id: "g".into(),
                        service_id: "service".into(),
                        route_id: "r".into(),
                        name: "g".into(),
                        priority: 0,
                    }],
                    signing_key: Some(crate::fixtures::signing_key_row()),
                    ..Default::default()
                };
                for (id, upstream) in [("a", &first), ("b", &second)] {
                    rows.replicas.push(replicas::Model {
                        readiness_path: None,
                        id: id.into(),
                        url: format!("http://{}/", upstream.addr),
                        ..crate::fixtures::replica()
                    });
                    rows.memberships.push(replica_group_memberships::Model {
                        replica_id: id.into(),
                        replica_group_id: "g".into(),
                        ..crate::fixtures::membership()
                    });
                }
                let gateway = Rc::new(
                    RequestPipeline::new(Router::new(Arc::new(Snapshot::compile(rows).unwrap())))
                        .unwrap(),
                );
                for _ in 0..4 {
                    let reply = send(&gateway, get("/_vanguard/middleware/auth")).await;
                    assert_eq!(reply.status, StatusCode::NOT_FOUND);
                }
                assert_eq!(first.observed.requests.get(), 0);
                assert_eq!(second.observed.requests.get(), 0);
                // Both replicas still take traffic: nothing counted against their health.
                for _ in 0..2 {
                    assert_eq!(send(&gateway, get("/orders")).await.status, StatusCode::OK);
                }
                assert_eq!(first.observed.requests.get(), 1);
                assert_eq!(second.observed.requests.get(), 1);
            })
            .await;
    }
}

#[test]
fn upstream_failures_have_stable_categories() {
    use crate::upstream::forward::ForwardError;
    use std::io::{Error, ErrorKind};
    let connect = |kind| ForwardError::Connect(Error::from(kind)).category();
    assert_eq!(connect(ErrorKind::ConnectionRefused), "connect_refused");
    assert_eq!(connect(ErrorKind::ConnectionReset), "connect_failed");
    assert_eq!(
        connect(ErrorKind::AddrNotAvailable),
        "local_ports_exhausted"
    );
    assert_eq!(connect(ErrorKind::HostUnreachable), "unreachable");
    assert_eq!(connect(ErrorKind::NetworkUnreachable), "unreachable");
    assert_eq!(ForwardError::Timeout.category(), "timeout");
    assert_eq!(ForwardError::InvalidTarget.category(), "invalid_target");
    assert_eq!(ForwardError::ReservedPath.category(), "reserved_path");
    assert!(!ForwardError::ReservedPath.before_sending());
}
