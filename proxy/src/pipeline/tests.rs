//! Phase mechanics, driven through `RequestPipeline::handle` with a test schedule.

use super::{
    Phase, RequestPipeline,
    exchange::{LocalResponse, RequestHead, ResponseHead},
};
use crate::routing::{Router, Snapshot};
use http_body_util::BodyExt;
use hyper::{Request, StatusCode, header::HeaderValue};
use sec::{Flow, Mut, Orchestrator, Read, orchestrator};
use std::{io, net::IpAddr, sync::Arc};
use vanguard_postgres::{
    models::{routes, services},
    routing::SnapshotRows,
};

async fn deny_on_header(
    head: Read<'_, RequestHead>,
    mut local: Mut<'_, LocalResponse>,
) -> sec::Result<Flow> {
    if head.headers().contains_key("x-fail") {
        return Err(io::Error::other("handler failed").into());
    }
    if head.headers().contains_key("x-deny") {
        local.message(StatusCode::FORBIDDEN, "denied");
        return Ok(Flow::Stop);
    }
    Ok(Flow::Continue)
}

async fn mark_response(mut response: Mut<'_, ResponseHead>) -> sec::Result<()> {
    response
        .headers
        .insert("x-response-phase", HeaderValue::from_static("ran"));
    Ok(())
}

fn pipeline() -> RequestPipeline {
    let snapshot = Snapshot::compile(SnapshotRows {
        revision: 1,
        services: vec![services::Model {
            id: "orders".into(),
            name: "orders".into(),
        }],
        routes: vec![routes::Model {
            id: "orders-route".into(),
            service_id: "orders".into(),
            name: "orders".into(),
            priority: 0,
            host: None,
            path_prefix: Some("/orders".into()),
            methods: Vec::new(),
            headers: "{}".parse().unwrap(),
            caller_group_id: None,
        }],
        plugins: Vec::new(),
        networks: Vec::new(),
    })
    .unwrap();
    let schedule = Orchestrator::new(orchestrator! {
        on Phase::Route { async super::route::select; }
        on Phase::Access { async deny_on_header; }
        on Phase::Balance { async super::balance::select; }
        on Phase::Response { async mark_response; }
    })
    .unwrap();
    RequestPipeline::with_schedule(Router::new(Arc::new(snapshot)), schedule)
}

struct Answer {
    status: StatusCode,
    response_phase: bool,
    body: String,
}

async fn send(pipeline: &RequestPipeline, path: &str, header: Option<&str>) -> Answer {
    let mut request = Request::builder().uri(path).header("host", "gateway");
    if let Some(header) = header {
        request = request.header(header, "1");
    }
    let peer: IpAddr = "192.0.2.10".parse().unwrap();
    let response = pipeline.handle(request.body(()).unwrap(), peer).await;
    Answer {
        status: response.status(),
        response_phase: response.headers().contains_key("x-response-phase"),
        body: String::from_utf8(
            response
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .to_vec(),
        )
        .unwrap(),
    }
}

#[tokio::test]
async fn unmatched_requests_get_kongs_404_without_plugin_phases() {
    let answer = send(&pipeline(), "/missing", None).await;
    assert_eq!(answer.status, StatusCode::NOT_FOUND);
    assert_eq!(
        answer.body,
        r#"{"message":"no Route matched with those values"}"#
    );
    assert!(!answer.response_phase);
}

#[tokio::test]
async fn matched_requests_reach_balance_then_the_response_phase() {
    let answer = send(&pipeline(), "/orders/1", None).await;
    assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(answer.response_phase);
}

#[tokio::test]
async fn a_stop_in_access_skips_balance_and_still_runs_the_response_phase() {
    let answer = send(&pipeline(), "/orders/1", Some("x-deny")).await;
    assert_eq!(answer.status, StatusCode::FORBIDDEN);
    assert_eq!(answer.body, r#"{"message":"denied"}"#);
    assert!(answer.response_phase);
}

#[tokio::test]
async fn a_failing_handler_answers_500_and_still_runs_the_response_phase() {
    let answer = send(&pipeline(), "/orders/1", Some("x-fail")).await;
    assert_eq!(answer.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(answer.body, r#"{"message":"An unexpected error occurred"}"#);
    assert!(answer.response_phase);
}

async fn reject_hop_by_hop(
    head: Read<'_, RequestHead>,
    mut local: Mut<'_, LocalResponse>,
) -> sec::Result<Flow> {
    let clean = ["connection", "keep-alive", "x-hop", "proxy-authorization"]
        .iter()
        .all(|name| !head.headers().contains_key(*name));
    if clean && head.headers().contains_key("x-end-to-end") {
        local.message(StatusCode::OK, "clean");
    } else {
        local.message(
            StatusCode::INTERNAL_SERVER_ERROR,
            "hop-by-hop header reached balance",
        );
    }
    Ok(Flow::Stop)
}

#[tokio::test]
async fn hop_by_hop_headers_are_gone_before_balance() {
    let base = pipeline();
    let schedule = Orchestrator::new(orchestrator! {
        on Phase::Route { async super::route::select; }
        on Phase::Balance { async reject_hop_by_hop; }
    })
    .unwrap();
    let pipeline = RequestPipeline::with_schedule(base.router.clone(), schedule);
    let request = Request::builder()
        .uri("/orders")
        .header("host", "gateway")
        .header("connection", "keep-alive, x-hop")
        .header("keep-alive", "timeout=5")
        .header("x-hop", "1")
        .header("proxy-authorization", "Basic abc")
        .header("x-end-to-end", "1")
        .body(())
        .unwrap();
    let response = pipeline
        .handle(request, "192.0.2.10".parse().unwrap())
        .await;
    assert_eq!(response.status(), StatusCode::OK);
}
