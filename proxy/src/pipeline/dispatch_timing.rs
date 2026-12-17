//! Per-request pipeline cost without sockets, for comparing SEC engines on one thread.
//! Run: `VANGUARD_TIMING=1 cargo test --release -p vanguard-proxy dispatch_timing -- --ignored --nocapture`.
//! Without `VANGUARD_TIMING` it returns at once, so `--include-ignored` runs stay quick.

use super::RequestPipeline;
use crate::routing::{Router, Snapshot};
use http_body_util::BodyExt;
use hyper::{Request, body::Bytes};
use serde_json::json;
use std::{rc::Rc, sync::Arc, time::Instant};
use vanguard_postgres::{
    models::{plugins, routes},
    routing::SnapshotRows,
};

const REQUESTS: u32 = 200_000;
const REPETITIONS: usize = 7;

fn pipeline() -> Rc<RequestPipeline> {
    let plugin = |name: &str, config: serde_json::Value| plugins::Model {
        id: name.into(),
        service_id: "service".into(),
        route_id: Some("all".into()),
        name: name.into(),
        config,
        enabled: true,
    };
    let snapshot = Snapshot::compile(SnapshotRows {
        revision: 1,
        services: vec![crate::fixtures::service()],
        routes: vec![routes::Model {
            id: "all".into(),
            name: "all".into(),
            path_prefix: Some("/all".into()),
            ..crate::fixtures::route()
        }],
        plugins: vec![
            plugin("correlation-id", json!({"echo_downstream": true})),
            plugin("cors", json!({"origins": ["https://app.example"]})),
            plugin("ip-restriction", json!({"allow": ["192.0.2.0/24"]})),
            plugin(
                "request-size-limiting",
                json!({"allowed_payload_size": 128}),
            ),
            plugin("rate-limiting", json!({"second": 1_000_000_000})),
            plugin(
                "request-transformer",
                json!({"add": {"headers": ["x-added:yes"]}}),
            ),
            plugin(
                "response-transformer",
                json!({"add": {"headers": ["x-added:yes"]}}),
            ),
        ],
        signing_key: Some(crate::fixtures::signing_key_row()),
        ..Default::default()
    })
    .unwrap();
    Rc::new(RequestPipeline::new(Router::new(Arc::new(snapshot))).unwrap())
}

/// The best of several runs, in nanoseconds per request.
async fn time(pipeline: &Rc<RequestPipeline>, path: &str) -> f64 {
    let mut best = f64::MAX;
    for _ in 0..REPETITIONS {
        let started = Instant::now();
        for _ in 0..REQUESTS {
            let request = Request::builder()
                .uri(path)
                .header("host", "gateway.test")
                .header("origin", "https://app.example")
                .body(Bytes::new())
                .unwrap();
            let response = pipeline.handle(request, crate::fixtures::client()).await;
            std::hint::black_box(response.into_body().collect().await.unwrap());
        }
        best = best.min(started.elapsed().as_nanos() as f64 / f64::from(REQUESTS));
    }
    best
}

#[test]
#[ignore = "timing; run in release with --ignored --nocapture"]
fn dispatch_timing() {
    if std::env::var_os("VANGUARD_TIMING").is_none() {
        return;
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    tokio::task::LocalSet::new().block_on(&runtime, async {
        let pipeline = pipeline();
        let unmatched = time(&pipeline, "/nowhere").await;
        let all_plugins = time(&pipeline, "/all").await;
        println!(
            "dispatch_timing unmatched_404_ns={unmatched:.0} all_plugins_503_ns={all_plugins:.0}"
        );
    });
}
