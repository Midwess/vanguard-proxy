//! Phase mechanics, driven through `RequestPipeline::handle` with a test schedule.

use super::{
    Phase, RequestPipeline,
    exchange::{LocalResponse, Outcome, RequestHead, ResponseHead, Termination},
};
use crate::routing::{Router, Snapshot};
use http_body_util::BodyExt;
use hyper::{Request, StatusCode, header::HeaderValue};
use sec::{Flow, Mut, Orchestrator, Read, orchestrator};
use std::{cell::RefCell, io, rc::Rc, sync::Arc};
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

fn pipeline() -> Rc<RequestPipeline> {
    let snapshot = Snapshot::compile(SnapshotRows {
        revision: 1,
        services: vec![services::Model {
            id: "orders".into(),
            name: "orders".into(),
            ..crate::fixtures::service()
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
            ..crate::fixtures::route()
        }],
        plugins: Vec::new(),
        networks: Vec::new(),
        signing_key: Some(crate::fixtures::signing_key_row()),
        ..Default::default()
    })
    .unwrap();
    let schedule = Orchestrator::new(orchestrator! {
        on Phase::Route { async super::route::select; }
        on Phase::Access { async deny_on_header; }
        on Phase::Balance { async super::balance::select; }
        on Phase::Response { async mark_response; }
        on Phase::Log { async record_completion; }
    })
    .unwrap();
    Rc::new(RequestPipeline::with_schedule(
        Router::new(Arc::new(snapshot)),
        schedule,
    ))
}

thread_local! {
    /// Completion records from this test's thread; each `#[tokio::test]` has its own.
    static COMPLETIONS: RefCell<Vec<(StatusCode, Outcome)>> = const { RefCell::new(Vec::new()) };
}

async fn record_completion(
    response: Read<'_, ResponseHead>,
    termination: Read<'_, Termination>,
) -> sec::Result<()> {
    COMPLETIONS.with_borrow_mut(|records| records.push((response.status, termination.outcome())));
    Ok(())
}

fn completions() -> Vec<(StatusCode, Outcome)> {
    COMPLETIONS.with_borrow(Clone::clone)
}

struct Answer {
    status: StatusCode,
    response_phase: bool,
    body: String,
}

async fn send(pipeline: &Rc<RequestPipeline>, path: &str, header: Option<&str>) -> Answer {
    let mut request = Request::builder().uri(path).header("host", "gateway");
    if let Some(header) = header {
        request = request.header(header, "1");
    }
    let response = pipeline
        .handle(request.body(()).unwrap(), crate::fixtures::client())
        .await;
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
    let clean = ["connection", "keep-alive", "x-foo", "proxy-authorization"]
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

/// Runs first in `Route` and in `Access`: a header the client listed in `Connection` and a
/// client's `vanguard-*` headers are gone before any phase, and the fixed hop-by-hop fields
/// are still there.
async fn reject_ingress_leftovers(
    head: Read<'_, RequestHead>,
    mut local: Mut<'_, LocalResponse>,
) -> sec::Result<Flow> {
    let headers = head.headers();
    let leftover = headers.contains_key("x-foo")
        || headers
            .keys()
            .any(|name| name.as_str().starts_with("vanguard-"));
    let fixed_kept = headers.contains_key("keep-alive") && headers.contains_key("connection");
    if leftover || !fixed_kept {
        local.message(StatusCode::INTERNAL_SERVER_ERROR, "ingress leftovers");
        return Ok(Flow::Stop);
    }
    Ok(Flow::Continue)
}

#[tokio::test]
async fn hop_by_hop_headers_are_gone_before_balance() {
    let base = pipeline();
    let schedule = Orchestrator::new(orchestrator! {
        on Phase::Route { async reject_ingress_leftovers; async super::route::select; }
        on Phase::Access { async reject_ingress_leftovers; }
        on Phase::Balance { async reject_hop_by_hop; }
    })
    .unwrap();
    let pipeline = Rc::new(RequestPipeline::with_schedule(
        base.router.clone(),
        schedule,
    ));
    let request = Request::builder()
        .uri("/orders")
        .header("host", "gateway")
        .header("connection", "keep-alive, X-Foo")
        .header("keep-alive", "timeout=5")
        .header("x-foo", "1")
        .header("proxy-authorization", "Basic abc")
        .header("x-end-to-end", "1")
        .header("Vanguard-Client-Ip", "10.0.0.1")
        .header("vanguard-route", "forged")
        .body(())
        .unwrap();
    let response = pipeline.handle(request, crate::fixtures::client()).await;
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(status, StatusCode::OK, "{body:?}");
}

mod completion {
    use super::*;

    #[tokio::test]
    async fn a_fully_sent_response_records_one_finished_completion() {
        let answer = send(&pipeline(), "/orders/1", None).await;
        assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            completions(),
            [(StatusCode::SERVICE_UNAVAILABLE, Outcome::Finished)]
        );
    }

    #[tokio::test]
    async fn unmatched_requests_are_recorded_too() {
        send(&pipeline(), "/missing", None).await;
        assert_eq!(completions(), [(StatusCode::NOT_FOUND, Outcome::Finished)]);
    }

    #[tokio::test]
    async fn a_response_dropped_before_its_body_ends_records_client_gone() {
        let pipeline = pipeline();
        let request = Request::builder().uri("/orders/1").body(()).unwrap();
        let response = pipeline.handle(request, crate::fixtures::client()).await;
        assert!(
            completions().is_empty(),
            "recorded before the response was sent"
        );
        drop(response);
        assert_eq!(
            completions(),
            [(StatusCode::SERVICE_UNAVAILABLE, Outcome::ClientGone)]
        );
    }

    #[tokio::test]
    async fn a_head_response_dropped_without_a_body_counts_as_finished() {
        let pipeline = pipeline();
        let request = Request::builder()
            .method("HEAD")
            .uri("/orders/1")
            .body(())
            .unwrap();
        drop(pipeline.handle(request, crate::fixtures::client()).await);
        assert_eq!(
            completions(),
            [(StatusCode::SERVICE_UNAVAILABLE, Outcome::Finished)]
        );
    }
}

mod cancellation {
    use super::*;

    #[tokio::test]
    async fn a_request_dropped_before_it_is_polled_still_records_one_completion() {
        let pipeline = pipeline();
        let request = Request::builder().uri("/orders/1").body(()).unwrap();
        drop(pipeline.handle(request, crate::fixtures::client()));
        assert_eq!(
            completions(),
            [(StatusCode::from_u16(499).unwrap(), Outcome::ClientGone)]
        );
    }
    use std::{future::Future, pin::pin, task::Context};

    async fn wait_forever() -> sec::Result<Flow> {
        std::future::pending::<()>().await;
        Ok(Flow::Continue)
    }

    #[tokio::test]
    async fn a_request_dropped_mid_phase_records_one_client_closed_completion() {
        let base = pipeline();
        let schedule = Orchestrator::new(orchestrator! {
            on Phase::Route { async super::super::route::select; }
            on Phase::Access { async wait_forever; }
            on Phase::Log { async record_completion; }
        })
        .unwrap();
        let pipeline = Rc::new(RequestPipeline::with_schedule(
            base.router().clone(),
            schedule,
        ));
        {
            let request = Request::builder().uri("/orders/1").body(()).unwrap();
            let mut handling = pin!(pipeline.handle(request, crate::fixtures::client()));
            let mut cx = Context::from_waker(std::task::Waker::noop());
            assert!(handling.as_mut().poll(&mut cx).is_pending());
            assert!(completions().is_empty());
        }
        assert_eq!(
            completions(),
            [(StatusCode::from_u16(499).unwrap(), Outcome::ClientGone)]
        );
    }
}
