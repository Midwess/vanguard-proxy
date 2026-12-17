//! The client IP through `RequestPipeline::handle`: caller groups, the completion record,
//! forwarding headers left as the client sent them, and the ingress order: the client IP
//! first, then removing `vanguard-*` and `Connection`-listed headers.

use super::{RequestPipeline, log::take_records};
use crate::{
    pipeline::exchange::Client,
    routing::{Listener, Router, Snapshot},
    upstream::{
        forward_tests::{Setup, base, send_from},
        testing::{Speaks, TestUpstream},
    },
};
use http_body_util::BodyExt;
use hyper::{Request, StatusCode, body::Bytes};
use serde_json::{Value, json};
use std::{collections::BTreeMap, rc::Rc, sync::Arc, time::Duration};
use tokio::task::LocalSet;
use vanguard_config::TrustedProxies;
use vanguard_postgres::{
    models::{caller_group_networks, caller_groups, routes},
    routing::SnapshotRows,
};

const BALANCERS: &str = "10.0.0.0/8";

fn trusting(list: &str) -> TrustedProxies {
    TrustedProxies::parse(list).unwrap()
}

fn from(peer: &str) -> Client {
    Client {
        peer: peer.parse().unwrap(),
        listener: Listener::Proxy,
    }
}

/// A request for the test route with these `X-Forwarded-For` lines and extra headers.
fn request(forwarded: &[&str], headers: &[(&str, &str)]) -> Request<Bytes> {
    let mut request = Request::builder()
        .uri("/r/items")
        .header("host", "client.example");
    for line in forwarded {
        request = request.header("x-forwarded-for", *line);
    }
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    request.body(Bytes::new()).unwrap()
}

fn only_record() -> BTreeMap<String, String> {
    let mut records = take_records();
    assert_eq!(records.len(), 1, "expected exactly one record: {records:?}");
    records.remove(0)
}

/// The route requires caller group `office` (`203.0.113.0/24`) and has no replicas, so a
/// match answers `503` and a miss answers `404`.
fn office_gateway(list: &str) -> Rc<RequestPipeline> {
    let snapshot = Snapshot::compile(SnapshotRows {
        revision: 1,
        services: vec![crate::fixtures::service()],
        routes: vec![routes::Model {
            path_prefix: Some("/r".into()),
            caller_group_id: Some("01JOFFICE".into()),
            ..crate::fixtures::route()
        }],
        caller_groups: vec![caller_groups::Model {
            id: "01JOFFICE".into(),
            name: "office".into(),
        }],
        networks: vec![caller_group_networks::Model {
            caller_group_id: "01JOFFICE".into(),
            network: "203.0.113.0/24".parse().unwrap(),
        }],
        signing_key: Some(crate::fixtures::signing_key_row()),
        ..Default::default()
    })
    .unwrap();
    Rc::new(
        RequestPipeline::new(Router::new(Arc::new(snapshot)))
            .unwrap()
            .with_trusted_proxies(Arc::new(trusting(list))),
    )
}

#[tokio::test]
async fn a_caller_group_matches_the_client_behind_a_trusted_balancer() {
    let gateway = office_gateway(BALANCERS);
    take_records();
    let response = gateway
        .handle(request(&["203.0.113.7"], &[]), from("10.0.0.5"))
        .await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    drop(response.into_body().collect().await);
    let record = only_record();
    assert_eq!(record["caller_group"], "office");
    assert_eq!(record["route"], "route");
    assert_eq!(record["client_ip"], "203.0.113.7");
}

#[tokio::test]
async fn a_caller_group_ignores_the_header_from_an_untrusted_peer() {
    let gateway = office_gateway(BALANCERS);
    take_records();
    let response = gateway
        .handle(request(&["203.0.113.7"], &[]), from("198.51.100.9"))
        .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    drop(response.into_body().collect().await);
    let record = only_record();
    assert!(!record.contains_key("caller_group"), "{record:?}");
    assert_eq!(record["client_ip"], "198.51.100.9");
}

mod completion_fields {
    use super::*;

    async fn recorded(list: &str, peer: &str, forwarded: &[&str]) -> (String, String) {
        let gateway = office_gateway(list);
        take_records();
        let response = gateway.handle(request(forwarded, &[]), from(peer)).await;
        drop(response.into_body().collect().await);
        let record = only_record();
        (record["client_ip"].clone(), record["peer"].clone())
    }

    #[tokio::test]
    async fn behind_a_trusted_peer_they_differ() {
        assert_eq!(
            recorded(BALANCERS, "10.0.0.5", &["203.0.113.7"]).await,
            ("203.0.113.7".into(), "10.0.0.5".into())
        );
    }

    #[tokio::test]
    async fn a_direct_client_has_both_equal() {
        assert_eq!(
            recorded("", "203.0.113.7", &[]).await,
            ("203.0.113.7".into(), "203.0.113.7".into())
        );
        // With nobody trusted, a forwarded header changes nothing.
        assert_eq!(
            recorded("", "203.0.113.7", &["198.51.100.9"]).await,
            ("203.0.113.7".into(), "203.0.113.7".into())
        );
    }

    #[tokio::test]
    async fn a_mapped_peer_is_logged_as_ipv4() {
        assert_eq!(
            recorded(BALANCERS, "::ffff:10.0.0.5", &["203.0.113.7"]).await,
            ("203.0.113.7".into(), "10.0.0.5".into())
        );
        assert_eq!(
            recorded("", "::ffff:10.0.0.5", &[]).await,
            ("10.0.0.5".into(), "10.0.0.5".into())
        );
    }
}

/// Through the real forwarder to a test upstream that reports each header line.
mod forwarding_headers {
    use super::*;

    async fn forwarded(
        list: &str,
        peer: &str,
        lines: &[&str],
        headers: &[(&str, &str)],
    ) -> (Value, BTreeMap<String, String>) {
        let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
        let gateway = Setup {
            trusted_proxies: trusting(list),
            ..Setup::to(base(&upstream, "http"))
        }
        .gateway();
        take_records();
        let reply = send_from(&gateway, request(lines, headers), from(peer)).await;
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
        (reply.body["header_lines"].clone(), only_record())
    }

    #[tokio::test]
    async fn the_clients_lines_arrive_unchanged_and_in_order() {
        LocalSet::new()
            .run_until(async {
                let lines = ["198.51.100.9, 203.0.113.7", "unknown", "10.0.0.5:4431"];
                for peer in ["10.0.0.5", "198.51.100.9"] {
                    let (received, _) = forwarded(BALANCERS, peer, &lines, &[]).await;
                    assert_eq!(received["x-forwarded-for"], json!(lines), "from {peer}");
                    assert!(received.get("x-real-ip").is_none(), "from {peer}");
                    assert!(received.get("forwarded").is_none(), "from {peer}");
                }
                // Nothing is added when the client sends none.
                let (received, _) = forwarded(BALANCERS, "10.0.0.5", &[], &[]).await;
                for name in ["x-forwarded-for", "x-real-ip", "forwarded"] {
                    assert!(received.get(name).is_none(), "{name} in {received}");
                }
            })
            .await;
    }

    #[tokio::test]
    async fn x_real_ip_alone_does_not_change_the_client_ip() {
        LocalSet::new()
            .run_until(async {
                let (received, record) = forwarded(
                    BALANCERS,
                    "10.0.0.5",
                    &[],
                    &[
                        ("x-real-ip", "198.51.100.9"),
                        ("forwarded", "for=198.51.100.9"),
                    ],
                )
                .await;
                assert_eq!(record["client_ip"], "10.0.0.5");
                assert_eq!(received["x-real-ip"], json!(["198.51.100.9"]));
                assert_eq!(received["forwarded"], json!(["for=198.51.100.9"]));
            })
            .await;
    }

    /// Ingress order: the client IP is resolved from the headers as received, before
    /// hop-by-hop removal. A client behind a trusted balancer that lists
    /// `x-forwarded-for` in `Connection` must not make the client IP fall back to the
    /// balancer. `Connection` removal runs at ingress too; it must stay after the
    /// resolution for this test to pass.
    #[tokio::test]
    async fn a_header_listed_in_connection_still_names_the_client() {
        LocalSet::new()
            .run_until(async {
                let (received, record) = forwarded(
                    BALANCERS,
                    "10.0.0.5",
                    &["203.0.113.7"],
                    &[("connection", "x-forwarded-for")],
                )
                .await;
                assert_eq!(record["client_ip"], "203.0.113.7");
                assert_eq!(record["peer"], "10.0.0.5");
                assert!(
                    received.get("x-forwarded-for").is_none(),
                    "a hop-by-hop header is not forwarded: {received}"
                );
            })
            .await;
    }
}
