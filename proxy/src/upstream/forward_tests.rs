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

struct Setup {
    url: String,
    strip_path: bool,
    preserve_host: bool,
    plugins: Vec<plugins::Model>,
    with_replica: bool,
    /// Connect, write, and read timeouts in milliseconds.
    timeouts: (i32, i32, i32),
}

impl Setup {
    fn to(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            strip_path: false,
            preserve_host: false,
            plugins: Vec::new(),
            with_replica: true,
            timeouts: (60_000, 60_000, 60_000),
        }
    }

    fn gateway(self) -> Rc<RequestPipeline> {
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
                path_prefix: Some("/r".into()),
                strip_path: self.strip_path,
                preserve_host: self.preserve_host,
                ..crate::fixtures::route()
            }],
            plugins: self.plugins,
            ..Default::default()
        };
        if self.with_replica {
            rows.replica_groups.push(replica_groups::Model {
                id: "g".into(),
                service_id: "service".into(),
                route_id: "r".into(),
                name: "g".into(),
                priority: 0,
            });
            rows.replicas.push(replicas::Model {
                service_id: "service".into(),
                id: "replica".into(),
                ip: None,
                url: self.url,
                weight: 1,
            });
            rows.memberships.push(replica_group_memberships::Model {
                service_id: "service".into(),
                replica_id: "replica".into(),
                replica_group_id: "g".into(),
            });
        }
        let router = Router::new(Arc::new(Snapshot::compile(rows).unwrap()));
        Rc::new(RequestPipeline::new(router).unwrap())
    }
}

struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    body: Value,
}

async fn send(gateway: &Rc<RequestPipeline>, request: Request<Bytes>) -> Reply {
    let response = gateway.handle(request, "192.0.2.10".parse().unwrap()).await;
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    Reply {
        status,
        headers,
        body: serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    }
}

fn get(path: &str) -> Request<Bytes> {
    Request::builder()
        .uri(path)
        .header("host", "client.example")
        .body(Bytes::new())
        .unwrap()
}

fn base(upstream: &TestUpstream, scheme: &str) -> String {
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
            let response = gateway.handle(request, "192.0.2.10".parse().unwrap()).await;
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
                let response = gateway.handle(request, "192.0.2.10".parse().unwrap()).await;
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
                let response = gateway
                    .handle(get("/r"), "192.0.2.10".parse().unwrap())
                    .await;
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
                service_id: "service".into(),
                id: id.clone(),
                ip: None,
                url: url.clone(),
                weight: 1,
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
    async fn a_failure_after_the_request_was_sent_is_not_retried() {
        LocalSet::new()
            .run_until(async {
                // Reads the request, then drops the connection without answering.
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                let accepted = Rc::new(std::cell::Cell::new(0));
                let counted = Rc::clone(&accepted);
                tokio::task::spawn_local(async move {
                    while let Ok((mut stream, _)) = listener.accept().await {
                        counted.set(counted.get() + 1);
                        let mut buffer = [0; 1024];
                        let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut buffer).await;
                    }
                });
                let backup = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = gateway(
                    &[
                        (format!("http://{addr}/"), 10),
                        (format!("http://{}/", backup.addr), 0),
                    ],
                    5,
                );
                assert_eq!(
                    send(&gateway, get("/r")).await.status,
                    StatusCode::BAD_GATEWAY
                );
                assert_eq!(accepted.get(), 1);
                assert_eq!(
                    backup.observed.requests.get(),
                    0,
                    "the request was replayed"
                );
            })
            .await;
    }
}
