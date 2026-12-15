//! Plugins run in Kong 3.9.5's priority order, highest first: correlation-id (100001),
//! cors (2000), ip-restriction (990), request-size-limiting (951), rate-limiting (910),
//! request-transformer (801), response-transformer (800). Each test pairs two plugins
//! whose result differs if they ran the other way round.

use super::{Disabled, PluginRow, gateway, gateway_with, get, send};
use crate::{
    pipeline::{RequestPipeline, exchange::Client},
    plugins::rate_limiting::RateCounters,
    routing::Listener,
};
use hyper::{Request, StatusCode};
use serde_json::json;
use std::{cell::RefCell, rc::Rc};

fn row(name: &'static str, config: serde_json::Value) -> PluginRow<'static> {
    PluginRow {
        route: Some("a"),
        name,
        config,
    }
}

/// Fixes the rate-limiting clock so a window cannot end mid-test.
fn fixed_clock(gateway: &Rc<RequestPipeline>) {
    gateway
        .router()
        .world()
        .resource::<RefCell<RateCounters>>()
        .unwrap()
        .borrow()
        .set_now_ms(1_797_317_181_000);
}

async fn status_from(
    gateway: &Rc<RequestPipeline>,
    peer: &str,
    request: Request<()>,
) -> StatusCode {
    let client = Client {
        peer: peer.parse().unwrap(),
        listener: Listener::Proxy,
    };
    gateway.handle(request, client).await.status()
}

#[tokio::test]
async fn correlation_id_runs_before_request_transformer() {
    let gateway = gateway(vec![
        row("correlation-id", json!({"echo_downstream": true})),
        row(
            "request-transformer",
            json!({"remove": {"headers": ["Kong-Request-ID"]}}),
        ),
    ]);
    let reply = send(&gateway, get("/a").body(()).unwrap()).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert!(
        !reply.upstream.contains_key("kong-request-id"),
        "the transformer ran after the ID was set"
    );
    assert!(
        reply.headers.contains_key("kong-request-id"),
        "the ID is still echoed"
    );
}

#[tokio::test]
async fn cors_answers_preflights_before_ip_restriction() {
    let gateway = gateway(vec![
        row("ip-restriction", json!({"deny": ["0.0.0.0/0", "::/0"]})),
        row("cors", json!({})),
    ]);
    let preflight = get("/a")
        .method("OPTIONS")
        .header("origin", "https://app.example")
        .header("access-control-request-method", "GET")
        .body(())
        .unwrap();
    let reply = send(&gateway, preflight).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.headers["access-control-allow-origin"], "*");

    let blocked = send(&gateway, get("/a").body(()).unwrap()).await;
    assert_eq!(blocked.status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn a_plugin_that_answers_skips_the_rest() {
    let gateway = gateway(vec![
        row("ip-restriction", json!({"deny": ["192.0.2.1"]})),
        row("rate-limiting", json!({"minute": 1, "limit_by": "service"})),
    ]);
    fixed_clock(&gateway);
    let request = || get("/a").body(()).unwrap();
    assert_eq!(
        status_from(&gateway, "192.0.2.1", request()).await,
        StatusCode::FORBIDDEN
    );
    // The denied request never reached rate-limiting, so the service's one request is left.
    assert_eq!(
        status_from(&gateway, "192.0.2.2", request()).await,
        StatusCode::OK
    );
    assert_eq!(
        status_from(&gateway, "192.0.2.2", request()).await,
        StatusCode::TOO_MANY_REQUESTS
    );
}

#[tokio::test]
async fn rate_limiting_reads_headers_before_request_transformer() {
    let gateway = gateway(vec![
        row(
            "request-transformer",
            json!({"remove": {"headers": ["x-key"]}}),
        ),
        row(
            "rate-limiting",
            json!({"minute": 1, "limit_by": "header", "header_name": "x-key"}),
        ),
    ]);
    fixed_clock(&gateway);
    let request = || get("/a").header("x-key", "shared").body(()).unwrap();
    assert_eq!(
        status_from(&gateway, "192.0.2.1", request()).await,
        StatusCode::OK
    );
    // Counted by the header, not the (different) client address.
    assert_eq!(
        status_from(&gateway, "192.0.2.2", request()).await,
        StatusCode::TOO_MANY_REQUESTS
    );
}

#[tokio::test]
async fn response_transformer_runs_after_the_correlation_echo() {
    let gateway = gateway(vec![
        row(
            "response-transformer",
            json!({"remove": {"headers": ["Kong-Request-ID"]}}),
        ),
        row("correlation-id", json!({"echo_downstream": true})),
    ]);
    let reply = send(&gateway, get("/a").body(()).unwrap()).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert!(!reply.headers.contains_key("kong-request-id"));
}

#[tokio::test]
async fn disabled_plugins_do_not_run() {
    let gateway = gateway_with(
        vec![row("correlation-id", json!({}))],
        Disabled(vec![
            row("ip-restriction", json!({"deny": ["0.0.0.0/0", "::/0"]})),
            row(
                "request-transformer",
                json!({"add": {"headers": ["x-added:yes"]}}),
            ),
        ]),
    );
    let reply = send(&gateway, get("/a").body(()).unwrap()).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert!(!reply.upstream.contains_key("x-added"));
    assert!(
        reply.upstream.contains_key("kong-request-id"),
        "enabled plugins still run"
    );
}
