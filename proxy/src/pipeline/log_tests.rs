//! `request.complete` records, read through the same key-value source the logger sees.

use super::{RequestPipeline, log::take_records};
use crate::{
    routing::{Router, Snapshot},
    upstream::{
        forward_tests::{Setup, base, get, send},
        testing::{Speaks, TestUpstream},
    },
};
use http_body_util::BodyExt;
use hyper::{Request, StatusCode, Version, body::Bytes};
use serde_json::json;
use std::{collections::BTreeMap, net::SocketAddr, rc::Rc, sync::Arc, time::Duration};
use tokio::task::LocalSet;
use vanguard_postgres::{
    models::{caller_group_networks, caller_groups, plugins, routes},
    routing::SnapshotRows,
};

type Record = BTreeMap<String, String>;

/// The one record a request produced, after clearing earlier ones on this thread.
fn only_record() -> Record {
    let mut records = take_records();
    assert_eq!(records.len(), 1, "expected exactly one record: {records:?}");
    records.remove(0)
}

fn is_request_id(value: &str) -> bool {
    value.len() == 32
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn closed_port() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

#[tokio::test]
async fn the_request_id_sent_upstream_is_the_logged_request_id() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            let gateway = Setup::to(base(&upstream, "http")).gateway();
            take_records();
            let reply = send(&gateway, get("/r")).await;
            assert_eq!(reply.status, StatusCode::OK);
            let record = only_record();
            assert_eq!(
                reply.body["header_lines"]["vanguard-request-id"],
                json!([record["request_id"]])
            );
        })
        .await;
}

#[tokio::test]
async fn a_forwarded_request_records_its_route_replica_and_upstream_outcome() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            let gateway = Setup::to(base(&upstream, "http")).gateway();
            take_records();
            let reply = send(&gateway, get("/r/items?token=secret")).await;
            assert_eq!(reply.status, StatusCode::OK);
            let record = only_record();
            assert_eq!(record["event"], "request.complete");
            assert!(is_request_id(&record["request_id"]), "{record:?}");
            assert_eq!(record["protocol"], "HTTP/1.1");
            assert_eq!(record["method"], "GET");
            assert_eq!(record["service"], "service");
            assert_eq!(record["route"], "route");
            assert_eq!(record["route_id"], "r");
            assert_eq!(record["tier"], "0");
            assert_eq!(record["replica"], "replica");
            assert_eq!(record["status"], "200");
            assert_eq!(record["outcome"], "upstream");
            for absent in ["caller_group", "grpc_status", "correlation_id"] {
                assert!(!record.contains_key(absent), "{absent} in {record:?}");
            }
        })
        .await;
}

#[tokio::test]
async fn every_request_gets_its_own_request_id() {
    LocalSet::new()
        .run_until(async {
            let gateway = Setup {
                with_replica: false,
                ..Setup::to("http://127.0.0.1:1/")
            }
            .gateway();
            take_records();
            send(&gateway, get("/r")).await;
            send(&gateway, get("/r")).await;
            let records = take_records();
            assert_eq!(records.len(), 2);
            assert_ne!(records[0]["request_id"], records[1]["request_id"]);
        })
        .await;
}

#[tokio::test]
async fn an_unmatched_request_records_a_gateway_answer_without_route_fields() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            let gateway = Setup::to(base(&upstream, "http")).gateway();
            take_records();
            let reply = send(&gateway, get("/elsewhere")).await;
            assert_eq!(reply.status, StatusCode::NOT_FOUND);
            let record = only_record();
            assert_eq!(record["status"], "404");
            assert_eq!(record["outcome"], "gateway");
            for absent in ["service", "route", "route_id", "tier", "replica"] {
                assert!(!record.contains_key(absent), "{absent} in {record:?}");
            }
        })
        .await;
}

#[tokio::test]
async fn an_upstream_that_misses_its_read_timeout_records_timeout() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::from_millis(400)).await;
            let gateway = Setup {
                timeouts: (1_000, 1_000, 100),
                ..Setup::to(base(&upstream, "http"))
            }
            .gateway();
            take_records();
            let reply = send(&gateway, get("/r")).await;
            assert_eq!(reply.status, StatusCode::GATEWAY_TIMEOUT);
            let record = only_record();
            assert_eq!(record["outcome"], "timeout");
            assert_eq!(record["replica"], "replica");
        })
        .await;
}

#[tokio::test]
async fn a_refused_upstream_records_an_upstream_error() {
    LocalSet::new()
        .run_until(async {
            let gateway = Setup::to(format!("http://{}/", closed_port())).gateway();
            take_records();
            let reply = send(&gateway, get("/r")).await;
            assert_eq!(reply.status, StatusCode::BAD_GATEWAY);
            assert!(!reply.headers.contains_key("x-vanguard-upstream-error"));
            assert!(!reply.headers.contains_key("vanguard-request-id"));
            let record = only_record();
            assert_eq!(record["status"], "502");
            assert_eq!(record["outcome"], "upstream_error");
        })
        .await;
}

#[tokio::test]
async fn development_upstream_errors_expose_a_category_and_matching_request_id() {
    LocalSet::new()
        .run_until(async {
            let timeout = TestUpstream::start(Speaks::Http1, Duration::from_millis(400)).await;
            for (url, status, category, message) in [
                (
                    format!("http://{}/", closed_port()),
                    StatusCode::BAD_GATEWAY,
                    "connect_refused",
                    "An invalid response was received from the upstream server",
                ),
                (
                    base(&timeout, "http"),
                    StatusCode::GATEWAY_TIMEOUT,
                    "timeout",
                    "The upstream server is timing out",
                ),
            ] {
                let baseline = Setup {
                    timeouts: (1_000, 1_000, 100),
                    ..Setup::to(url)
                }
                .gateway();
                let development = Rc::new(
                    RequestPipeline::new(baseline.router().clone())
                        .unwrap()
                        .with_development(true),
                );
                take_records();
                let reply = send(&development, get("/r")).await;
                assert_eq!(reply.status, status);
                assert_eq!(reply.body, json!({"message": message}));
                assert_eq!(reply.headers["x-vanguard-upstream-error"], category);
                assert_eq!(
                    reply.headers["vanguard-request-id"],
                    only_record()["request_id"]
                );
            }
        })
        .await;
}

#[tokio::test]
async fn grpc_status_comes_from_the_upstream_trailers() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::H2c, Duration::ZERO).await;
            let gateway = Setup::to(format!("grpc://{}/", upstream.addr)).gateway();
            take_records();
            let request = Request::builder()
                .version(Version::HTTP_2)
                .uri("http://client.example/r/pkg.Service/Call")
                .header("content-type", "application/grpc")
                .header("x-want-grpc-status", "7")
                .body(Bytes::new())
                .unwrap();
            let reply = send(&gateway, request).await;
            assert_eq!(reply.status, StatusCode::OK);
            let record = only_record();
            assert_eq!(record["protocol"], "HTTP/2");
            assert_eq!(record["grpc_status"], "7");
            assert_eq!(record["outcome"], "upstream");
        })
        .await;
}

#[tokio::test]
async fn a_client_that_drops_the_response_records_client_gone() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            let gateway = Setup::to(base(&upstream, "http")).gateway();
            take_records();
            let request = Request::builder()
                .uri("/r")
                .header("x-stall-ms", "5000")
                .body(Bytes::new())
                .unwrap();
            let response = gateway.handle(request, crate::fixtures::client()).await;
            assert_eq!(response.status(), StatusCode::OK);
            let mut body = response.into_body();
            body.frame().await.expect("the first frame").unwrap();
            assert!(take_records().is_empty(), "recorded before the body ended");
            drop(body);
            let record = only_record();
            assert_eq!(record["status"], "200");
            assert_eq!(record["outcome"], "client_gone");
        })
        .await;
}

#[tokio::test]
async fn the_correlation_id_is_recorded_when_the_plugin_sets_one() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            let gateway = Setup {
                plugins: vec![plugins::Model {
                    id: "correlation".into(),
                    service_id: "service".into(),
                    route_id: None,
                    name: "correlation-id".into(),
                    config: json!({"echo_downstream": true}),
                    enabled: true,
                }],
                ..Setup::to(base(&upstream, "http"))
            }
            .gateway();
            take_records();
            let reply = send(&gateway, get("/r")).await;
            let echoed = reply.headers["kong-request-id"].to_str().unwrap();
            let record = only_record();
            assert_eq!(record["correlation_id"], echoed);
            assert_ne!(record["request_id"], echoed, "the gateway ID is separate");
        })
        .await;
}

#[tokio::test]
async fn the_clients_caller_group_is_recorded_by_name() {
    let snapshot = Snapshot::compile(SnapshotRows {
        revision: 1,
        services: vec![crate::fixtures::service()],
        routes: vec![routes::Model {
            path_prefix: Some("/r".into()),
            ..crate::fixtures::route()
        }],
        caller_groups: vec![caller_groups::Model {
            id: "01JOFFICE".into(),
            name: "office".into(),
        }],
        networks: vec![caller_group_networks::Model {
            caller_group_id: "01JOFFICE".into(),
            network: "192.0.2.0/24".parse().unwrap(),
        }],
        signing_key: Some(crate::fixtures::signing_key_row()),
        ..Default::default()
    })
    .unwrap();
    let gateway = Rc::new(RequestPipeline::new(Router::new(Arc::new(snapshot))).unwrap());
    take_records();
    // The route has no replicas, so the gateway answers 503 after matching it.
    let response = gateway.handle(get("/r"), crate::fixtures::client()).await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    drop(response.into_body().collect().await);
    let record = only_record();
    assert_eq!(record["caller_group"], "office");
    assert_eq!(record["outcome"], "gateway");
}

fn micros(record: &Record, field: &str) -> u64 {
    record
        .get(field)
        .unwrap_or_else(|| panic!("{field} missing from {record:?}"))
        .parse()
        .unwrap()
}

#[tokio::test]
async fn a_forwarded_request_records_every_timing() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            let gateway = Setup::to(base(&upstream, "http")).gateway();
            take_records();
            send(&gateway, get("/r")).await;
            let record = only_record();
            let total = micros(&record, "total_us");
            for field in ["gateway_us", "upstream_ttfb_us", "response_stream_us"] {
                assert!(
                    micros(&record, field) <= total,
                    "{field} > total in {record:?}"
                );
            }
            assert!(!record.contains_key("middleware_us"), "no middleware ran");
        })
        .await;
}

#[tokio::test]
async fn a_local_answer_records_no_upstream_timing() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            let gateway = Setup::to(base(&upstream, "http")).gateway();
            take_records();
            send(&gateway, get("/elsewhere")).await;
            let record = only_record();
            let total = micros(&record, "total_us");
            assert!(micros(&record, "gateway_us") <= total);
            assert!(micros(&record, "response_stream_us") <= total);
            assert!(!record.contains_key("upstream_ttfb_us"), "{record:?}");
        })
        .await;
}

#[tokio::test]
async fn a_slow_upstream_head_counts_as_upstream_time_not_gateway_time() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::from_millis(200)).await;
            let gateway = Setup::to(base(&upstream, "http")).gateway();
            take_records();
            send(&gateway, get("/r")).await;
            let record = only_record();
            assert!(micros(&record, "upstream_ttfb_us") >= 200_000, "{record:?}");
            assert!(micros(&record, "gateway_us") < 100_000, "{record:?}");
            assert!(
                micros(&record, "response_stream_us") < 100_000,
                "{record:?}"
            );
        })
        .await;
}

#[tokio::test]
async fn a_slow_body_counts_as_response_stream_time() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            let gateway = Setup::to(base(&upstream, "http")).gateway();
            take_records();
            let request = Request::builder()
                .uri("/r")
                .header("x-stall-ms", "300")
                .body(Bytes::new())
                .unwrap();
            send(&gateway, request).await;
            let record = only_record();
            assert!(
                micros(&record, "response_stream_us") >= 250_000,
                "{record:?}"
            );
            assert!(micros(&record, "upstream_ttfb_us") < 100_000, "{record:?}");
            assert!(micros(&record, "total_us") >= 300_000, "{record:?}");
        })
        .await;
}
