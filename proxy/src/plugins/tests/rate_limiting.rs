//! Adapted from Kong 3.9.5 `spec/03-plugins/23-rate-limiting/04-access_spec.lua`, with a
//! fixed clock so window boundaries cannot make results flaky.

use super::{Disabled, PluginRow, gateway, gateway_trusting, gateway_with};
use crate::{
    pipeline::{RequestPipeline, exchange::Client},
    plugins::rate_limiting::{PerWorkerWarnings, RateCounters},
    routing::{Listener, Snapshot},
};
use http_body_util::BodyExt;
use hyper::{HeaderMap, Request, StatusCode};
use serde_json::{Value, json};
use std::{cell::RefCell, rc::Rc, sync::Arc};

/// 2026-12-15T06:46:21Z: 21 seconds into its minute.
const NOW_MS: u64 = 1_797_317_181_000;

struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    body: String,
}

fn limited(rows: Vec<PluginRow<'_>>) -> Rc<RequestPipeline> {
    let gateway = gateway(rows);
    set_clock(&gateway, NOW_MS);
    gateway
}

/// Like `limited`, trusting balancers in `10.0.0.0/8` to forward the client IP.
fn limited_behind_balancers(rows: Vec<PluginRow<'_>>) -> Rc<RequestPipeline> {
    let gateway = gateway_trusting(rows, "10.0.0.0/8");
    set_clock(&gateway, NOW_MS);
    gateway
}

fn set_clock(gateway: &Rc<RequestPipeline>, now_ms: u64) {
    gateway
        .router()
        .world()
        .resource::<RefCell<RateCounters>>()
        .unwrap()
        .borrow()
        .set_now_ms(now_ms);
}

fn on_route(config: Value) -> Vec<PluginRow<'static>> {
    vec![PluginRow {
        route: Some("a"),
        name: "rate-limiting",
        config,
    }]
}

async fn call(
    gateway: &Rc<RequestPipeline>,
    path: &str,
    peer: &str,
    headers: &[(&str, &str)],
) -> Reply {
    let mut request = Request::builder().uri(path).header("host", "gateway");
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let client = Client {
        peer: peer.parse().unwrap(),
        listener: Listener::Proxy,
    };
    let response = gateway.handle(request.body(()).unwrap(), client).await;
    let status = response.status();
    let headers = response.headers().clone();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    Reply {
        status,
        headers,
        body: String::from_utf8(body.to_vec()).unwrap(),
    }
}

fn header<'a>(reply: &'a Reply, name: &str) -> Option<&'a str> {
    reply.headers.get(name).map(|value| value.to_str().unwrap())
}

#[tokio::test]
async fn blocks_after_the_limit_with_kongs_headers() {
    let gateway = limited(on_route(json!({"minute": 6})));
    for expected_remaining in (0..6).rev() {
        let reply = call(&gateway, "/a", "192.0.2.1", &[]).await;
        assert_eq!(reply.status, StatusCode::OK);
        let remaining = expected_remaining.to_string();
        assert_eq!(header(&reply, "x-ratelimit-limit-minute"), Some("6"));
        assert_eq!(
            header(&reply, "x-ratelimit-remaining-minute"),
            Some(remaining.as_str())
        );
        assert_eq!(header(&reply, "ratelimit-limit"), Some("6"));
        assert_eq!(
            header(&reply, "ratelimit-remaining"),
            Some(remaining.as_str())
        );
        assert_eq!(header(&reply, "ratelimit-reset"), Some("39"));
    }
    let blocked = call(&gateway, "/a", "192.0.2.1", &[]).await;
    assert_eq!(blocked.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(blocked.body, r#"{"message":"API rate limit exceeded"}"#);
    assert_eq!(header(&blocked, "x-ratelimit-remaining-minute"), Some("0"));
    assert_eq!(header(&blocked, "retry-after"), Some("39"));

    // The next minute starts a fresh window.
    set_clock(&gateway, NOW_MS + 39_000);
    assert_eq!(
        call(&gateway, "/a", "192.0.2.1", &[]).await.status,
        StatusCode::OK
    );
}

#[tokio::test]
async fn counts_each_client_address_separately() {
    let gateway = limited(on_route(json!({"minute": 1})));
    assert_eq!(
        call(&gateway, "/a", "192.0.2.1", &[]).await.status,
        StatusCode::OK
    );
    assert_eq!(
        call(&gateway, "/a", "192.0.2.1", &[]).await.status,
        StatusCode::TOO_MANY_REQUESTS
    );
    assert_eq!(
        call(&gateway, "/a", "192.0.2.2", &[]).await.status,
        StatusCode::OK
    );
}

#[tokio::test]
async fn the_tightest_limit_drives_the_standard_headers() {
    let gateway = limited(on_route(json!({"minute": 3, "hour": 5})));
    let first = call(&gateway, "/a", "192.0.2.1", &[]).await;
    assert_eq!(header(&first, "x-ratelimit-remaining-minute"), Some("2"));
    assert_eq!(header(&first, "x-ratelimit-remaining-hour"), Some("4"));
    assert_eq!(header(&first, "ratelimit-limit"), Some("3"));
    for _ in 0..2 {
        call(&gateway, "/a", "192.0.2.1", &[]).await;
    }
    assert_eq!(
        call(&gateway, "/a", "192.0.2.1", &[]).await.status,
        StatusCode::TOO_MANY_REQUESTS
    );

    // A new minute, but the hour still has room for two more.
    set_clock(&gateway, NOW_MS + 60_000);
    for _ in 0..2 {
        assert_eq!(
            call(&gateway, "/a", "192.0.2.1", &[]).await.status,
            StatusCode::OK
        );
    }
    let blocked = call(&gateway, "/a", "192.0.2.1", &[]).await;
    assert_eq!(blocked.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(header(&blocked, "ratelimit-limit"), Some("5"));
}

#[tokio::test]
async fn limits_by_header_value_falling_back_to_the_client_address() {
    let gateway = limited(on_route(
        json!({"minute": 1, "limit_by": "header", "header_name": "x-api-key"}),
    ));
    assert_eq!(
        call(&gateway, "/a", "192.0.2.1", &[("x-api-key", "one")])
            .await
            .status,
        StatusCode::OK
    );
    assert_eq!(
        call(&gateway, "/a", "192.0.2.1", &[("x-api-key", "one")])
            .await
            .status,
        StatusCode::TOO_MANY_REQUESTS
    );
    assert_eq!(
        call(&gateway, "/a", "192.0.2.1", &[("x-api-key", "two")])
            .await
            .status,
        StatusCode::OK
    );
    assert_eq!(
        call(&gateway, "/a", "192.0.2.1", &[]).await.status,
        StatusCode::OK
    );
}

#[tokio::test]
async fn limits_by_path_or_service() {
    let by_path = limited(on_route(
        json!({"minute": 1, "limit_by": "path", "path": "/a/limited"}),
    ));
    assert_eq!(
        call(&by_path, "/a/limited", "192.0.2.1", &[]).await.status,
        StatusCode::OK
    );
    assert_eq!(
        call(&by_path, "/a/limited", "192.0.2.2", &[]).await.status,
        StatusCode::TOO_MANY_REQUESTS,
        "the path, not the client, is counted"
    );

    let by_service = limited(vec![PluginRow {
        route: None,
        name: "rate-limiting",
        config: json!({"minute": 1, "limit_by": "service"}),
    }]);
    assert_eq!(
        call(&by_service, "/a", "192.0.2.1", &[]).await.status,
        StatusCode::OK
    );
    assert_eq!(
        call(&by_service, "/b", "192.0.2.2", &[]).await.status,
        StatusCode::TOO_MANY_REQUESTS,
        "a service-level plugin shares its counter across routes"
    );
}

#[tokio::test]
async fn can_hide_headers_and_customize_the_rejection() {
    let gateway = limited(on_route(json!({
        "minute": 1, "hide_client_headers": true, "error_code": 503, "error_message": "Slow down"
    })));
    let allowed = call(&gateway, "/a", "192.0.2.1", &[]).await;
    assert_eq!(header(&allowed, "x-ratelimit-limit-minute"), None);
    assert_eq!(header(&allowed, "ratelimit-limit"), None);
    let blocked = call(&gateway, "/a", "192.0.2.1", &[]).await;
    assert_eq!(blocked.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(blocked.body, r#"{"message":"Slow down"}"#);
    assert_eq!(header(&blocked, "retry-after"), None);
}

#[tokio::test]
async fn a_configuration_reload_keeps_the_counters() {
    let rows = on_route(json!({"minute": 2}));
    let gateway = limited(on_route(json!({"minute": 2})));
    call(&gateway, "/a", "192.0.2.1", &[]).await;

    // Publish the same plugin in a new snapshot, as a reload would.
    let fresh = super::gateway(rows);
    let snapshot: Arc<Snapshot> = Arc::clone(&fresh.router().snapshot().borrow());
    gateway.router().snapshot().replace(snapshot);
    call(&gateway, "/a", "192.0.2.1", &[]).await;
    assert_eq!(
        call(&gateway, "/a", "192.0.2.1", &[]).await.status,
        StatusCode::TOO_MANY_REQUESTS
    );
}

#[tokio::test]
async fn clients_behind_one_trusted_balancer_have_their_own_counters() {
    for config in [
        json!({"minute": 1}),
        // The header fallback is the client IP too.
        json!({"minute": 1, "limit_by": "header", "header_name": "x-api-key"}),
    ] {
        let gateway = limited_behind_balancers(on_route(config.clone()));
        let first = [("x-forwarded-for", "203.0.113.7")];
        let second = [("x-forwarded-for", "203.0.113.8")];
        assert_eq!(
            call(&gateway, "/a", "10.0.0.5", &first).await.status,
            StatusCode::OK,
            "{config}"
        );
        assert_eq!(
            call(&gateway, "/a", "10.0.0.5", &second).await.status,
            StatusCode::OK,
            "{config}"
        );
        assert_eq!(
            call(&gateway, "/a", "10.0.0.5", &first).await.status,
            StatusCode::TOO_MANY_REQUESTS,
            "{config}"
        );
    }
}

#[tokio::test]
async fn spoofed_addresses_from_an_untrusted_peer_share_its_counter() {
    let gateway = limited_behind_balancers(on_route(json!({"minute": 1})));
    assert_eq!(
        call(
            &gateway,
            "/a",
            "198.51.100.9",
            &[("x-forwarded-for", "203.0.113.7")]
        )
        .await
        .status,
        StatusCode::OK
    );
    assert_eq!(
        call(
            &gateway,
            "/a",
            "198.51.100.9",
            &[("x-forwarded-for", "203.0.113.8")]
        )
        .await
        .status,
        StatusCode::TOO_MANY_REQUESTS
    );
}

#[test]
fn several_workers_warn_once_for_each_local_rate_limit() {
    let snapshot_of = |gateway: Rc<RequestPipeline>| -> Arc<Snapshot> {
        Arc::clone(&gateway.router().snapshot().borrow())
    };
    let rate_limit = |route: Option<&'static str>| PluginRow {
        route,
        name: "rate-limiting",
        config: json!({"minute": 2}),
    };
    // `plugin-0` on route `a`; `plugin-1` stored disabled.
    let first = snapshot_of(gateway_with(
        vec![rate_limit(Some("a"))],
        Disabled(vec![rate_limit(None)]),
    ));
    let mut warnings = PerWorkerWarnings::default();
    assert_eq!(warnings.check(&first, 4), [Box::from("plugin-0")]);
    // A reload with the same plugin does not repeat it.
    assert!(warnings.check(&first, 4).is_empty());
    // A reload that enables `plugin-1` names only it.
    let second = snapshot_of(gateway(vec![rate_limit(Some("a")), rate_limit(None)]));
    assert_eq!(warnings.check(&second, 4), [Box::from("plugin-1")]);
    // Removed and added again: named again.
    let none = snapshot_of(gateway(Vec::new()));
    assert!(warnings.check(&none, 4).is_empty());
    assert_eq!(
        warnings.check(&second, 4),
        [Box::from("plugin-0"), Box::from("plugin-1")]
    );
    // One worker counts exactly; nothing to warn about.
    assert!(PerWorkerWarnings::default().check(&second, 1).is_empty());
}
