//! Adapted from Kong 3.9.5 `spec/03-plugins/11-correlation-id/01-access_spec.lua`.

use super::{PluginRow, gateway, get, send};
use serde_json::json;

fn is_uuid(value: &str) -> bool {
    let parts: Vec<_> = value.split('-').collect();
    let lengths: Vec<_> = parts.iter().map(|part| part.len()).collect();
    lengths == [8, 4, 4, 4, 12]
        && value
            .chars()
            .all(|c| c == '-' || c.is_ascii_digit() || ('a'..='f').contains(&c))
        && parts[2].starts_with('4')
}

fn on_route_a(config: serde_json::Value) -> Vec<PluginRow<'static>> {
    vec![PluginRow {
        route: Some("a"),
        name: "correlation-id",
        config,
    }]
}

#[tokio::test]
async fn uuid_counter_increments_per_worker() {
    let gateway = gateway(on_route_a(json!({})));
    let first = send(&gateway, get("/a").body(()).unwrap()).await;
    let second = send(&gateway, get("/a").body(()).unwrap()).await;
    let id = |reply: &super::Reply| {
        reply.upstream["kong-request-id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let (first, second) = (id(&first), id(&second));
    let (worker, counter) = first.split_once('#').expect("uuid#counter");
    assert!(is_uuid(worker), "{first}");
    assert_eq!(counter, "1");
    assert_eq!(second, format!("{worker}#2"));
}

#[tokio::test]
async fn uuid_generator_is_unique_per_request() {
    let gateway = gateway(on_route_a(json!({"generator": "uuid"})));
    let first = send(&gateway, get("/a").body(()).unwrap()).await;
    let second = send(&gateway, get("/a").body(()).unwrap()).await;
    let first = first.upstream["kong-request-id"]
        .as_str()
        .unwrap()
        .to_owned();
    let second = second.upstream["kong-request-id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(is_uuid(&first) && is_uuid(&second), "{first} {second}");
    assert_ne!(first, second);
}

#[tokio::test]
async fn preserves_an_existing_header_and_regenerates_blank_ones() {
    let gateway = gateway(on_route_a(json!({})));
    let kept = send(
        &gateway,
        get("/a")
            .header("kong-request-id", "foobar")
            .body(())
            .unwrap(),
    )
    .await;
    assert_eq!(kept.upstream["kong-request-id"], "foobar");

    for blank in ["", " "] {
        let reply = send(
            &gateway,
            get("/a").header("kong-request-id", blank).body(()).unwrap(),
        )
        .await;
        let id = reply.upstream["kong-request-id"].as_str().unwrap();
        assert!(id.contains('#'), "blank {blank:?} kept as {id:?}");
    }
}

#[tokio::test]
async fn uses_a_custom_header_name() {
    let gateway = gateway(on_route_a(json!({"header_name": "Foo-Bar-Id"})));
    let reply = send(&gateway, get("/a").body(()).unwrap()).await;
    assert!(reply.upstream["foo-bar-id"].as_str().unwrap().contains('#'));
    assert!(!reply.upstream.contains_key("kong-request-id"));
}

#[tokio::test]
async fn echoes_downstream_only_when_asked() {
    let gateway = gateway(vec![
        PluginRow {
            route: Some("a"),
            name: "correlation-id",
            config: json!({"echo_downstream": true}),
        },
        PluginRow {
            route: Some("b"),
            name: "correlation-id",
            config: json!({}),
        },
    ]);
    let echoed = send(&gateway, get("/a").body(()).unwrap()).await;
    assert_eq!(
        echoed.headers["kong-request-id"].to_str().unwrap(),
        echoed.upstream["kong-request-id"].as_str().unwrap()
    );
    let silent = send(&gateway, get("/b").body(()).unwrap()).await;
    assert!(silent.headers.get("kong-request-id").is_none());
}

#[tokio::test]
async fn echoes_on_local_error_responses() {
    // The production Balance answers 503 until forwarding exists, like an upstream timeout.
    let pipeline = std::rc::Rc::new(crate::pipeline::RequestPipeline::with_schedule(
        gateway(on_route_a(json!({"echo_downstream": true})))
            .router()
            .clone(),
        sec::Orchestrator::new(crate::pipeline::schedule!(crate::pipeline::balance::select))
            .unwrap(),
    ));
    let reply = send(
        &pipeline,
        get("/a")
            .header("kong-request-id", "my id")
            .body(())
            .unwrap(),
    )
    .await;
    assert_eq!(reply.status, hyper::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(reply.headers["kong-request-id"], "my id");
}

#[tokio::test]
async fn generates_in_the_response_phase_when_access_did_not_run() {
    let router = gateway(on_route_a(json!({"echo_downstream": true})))
        .router()
        .clone();
    let schedule = sec::Orchestrator::new(sec::orchestrator! {
        on crate::pipeline::Phase::Route { async crate::pipeline::route::select; }
        on crate::pipeline::Phase::Balance { async crate::pipeline::balance::select; }
        on crate::pipeline::Phase::Response { async crate::plugins::correlation_id::response; }
    })
    .unwrap();
    let pipeline = std::rc::Rc::new(crate::pipeline::RequestPipeline::with_schedule(
        router, schedule,
    ));
    let reply = send(&pipeline, get("/a").body(()).unwrap()).await;
    assert!(
        reply.headers["kong-request-id"]
            .to_str()
            .unwrap()
            .contains('#')
    );

    let reply = send(
        &pipeline,
        get("/a")
            .header("kong-request-id", "my very personal id")
            .body(())
            .unwrap(),
    )
    .await;
    assert_eq!(reply.headers["kong-request-id"], "my very personal id");
}
