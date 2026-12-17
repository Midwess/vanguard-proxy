//! Plugin behavior through `RequestPipeline::handle`, using the production handler order.
//!
//! The test `Balance` handler answers `200` with the request headers it would forward
//! upstream as a JSON object, so tests can observe what an upstream would receive.

mod correlation_id;
mod cors;
mod ip_restriction;
mod listener;
mod order;
mod rate_limiting;
mod request_size;
mod request_transformer;
mod response_transformer;

use crate::{
    pipeline::{
        RequestPipeline,
        exchange::{LocalResponse, RequestHead},
    },
    routing::{Router, Snapshot},
};
use http_body_util::BodyExt;
use hyper::{HeaderMap, Request, StatusCode, body::Bytes};
use sec::{Flow, Mut, Read};
use serde_json::{Map, Value};
use std::{rc::Rc, sync::Arc};
use vanguard_config::TrustedProxies;
use vanguard_postgres::{
    models::{plugins, routes, services},
    routing::SnapshotRows,
};

/// Answers locally with the headers an upstream would receive. A request header
/// `x-upstream-headers: name=value;name=value` makes the stand-in upstream send those
/// response headers too.
pub(super) async fn echo_upstream_headers(
    head: Read<'_, RequestHead>,
    mut local: Mut<'_, LocalResponse>,
) -> sec::Result<Flow> {
    let mut received = Map::new();
    for (name, value) in head.headers() {
        received.insert(
            name.as_str().to_owned(),
            Value::String(value.to_str().unwrap_or("<binary>").to_owned()),
        );
    }
    let mut headers = HeaderMap::new();
    headers.insert("content-type", "application/json".parse().unwrap());
    if let Some(sent) = head.headers().get("x-upstream-headers") {
        for pair in sent.to_str().unwrap().split(';') {
            let (name, value) = pair.split_once('=').unwrap();
            headers.append(
                hyper::header::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                value.parse().unwrap(),
            );
        }
    }
    local.reply(
        StatusCode::OK,
        headers,
        Bytes::from(Value::Object(received).to_string()),
    );
    Ok(Flow::Stop)
}

/// One plugin row: `route` is `None` for a service-level plugin.
pub(super) struct PluginRow<'a> {
    pub route: Option<&'a str>,
    pub name: &'a str,
    pub config: Value,
}

/// Rows a test stores disabled.
pub(super) struct Disabled<'a>(pub Vec<PluginRow<'a>>);

/// A service `orders` with routes `a` (`/a`) and `b` (`/b`).
pub(super) fn gateway(rows: Vec<PluginRow<'_>>) -> Rc<RequestPipeline> {
    gateway_with(rows, Disabled(Vec::new()))
}

/// Like `gateway`, also storing `disabled` rows with `enabled: false`.
pub(super) fn gateway_with(
    rows: Vec<PluginRow<'_>>,
    disabled: Disabled<'_>,
) -> Rc<RequestPipeline> {
    pipeline(rows, disabled, TrustedProxies::default())
}

/// Like `gateway`, taking the client IP from `X-Forwarded-For` when the peer is in
/// `list` (`VANGUARD_TRUSTED_IPS` syntax).
pub(super) fn gateway_trusting(rows: Vec<PluginRow<'_>>, list: &str) -> Rc<RequestPipeline> {
    pipeline(
        rows,
        Disabled(Vec::new()),
        TrustedProxies::parse(list).expect("a valid trusted proxy list"),
    )
}

fn pipeline(
    rows: Vec<PluginRow<'_>>,
    disabled: Disabled<'_>,
    trusted_proxies: TrustedProxies,
) -> Rc<RequestPipeline> {
    let route = |id: &str| routes::Model {
        id: id.into(),
        service_id: "orders".into(),
        name: id.into(),
        priority: 0,
        host: None,
        path_prefix: Some(format!("/{id}")),
        methods: Vec::new(),
        headers: Value::Object(Map::new()),
        caller_group_id: None,
        ..crate::fixtures::route()
    };
    let plugins = rows
        .into_iter()
        .map(|row| (row, true))
        .chain(disabled.0.into_iter().map(|row| (row, false)))
        .enumerate()
        .map(|(index, (row, enabled))| plugins::Model {
            id: format!("plugin-{index}"),
            service_id: "orders".into(),
            route_id: row.route.map(Into::into),
            name: row.name.into(),
            config: row.config,
            enabled,
        })
        .collect();
    let snapshot = Snapshot::compile(SnapshotRows {
        revision: 1,
        services: vec![services::Model {
            id: "orders".into(),
            name: "orders".into(),
            ..crate::fixtures::service()
        }],
        routes: vec![route("a"), route("b")],
        plugins,
        networks: Vec::new(),
        signing_key: Some(crate::fixtures::signing_key_row()),
        ..Default::default()
    })
    .expect("test snapshot compiles");
    let schedule =
        sec::Orchestrator::new(crate::pipeline::schedule!(echo_upstream_headers)).unwrap();
    Rc::new(
        RequestPipeline::with_schedule(Router::new(Arc::new(snapshot)), schedule)
            .with_trusted_proxies(Arc::new(trusted_proxies)),
    )
}

pub(super) struct Reply {
    pub status: StatusCode,
    pub headers: HeaderMap,
    /// Headers the upstream would receive, when the request reached `Balance`.
    pub upstream: Map<String, Value>,
}

pub(super) async fn send(gateway: &Rc<RequestPipeline>, request: Request<()>) -> Reply {
    let response = gateway.handle(request, crate::fixtures::client()).await;
    let status = response.status();
    let headers = response.headers().clone();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let upstream = match serde_json::from_slice(&body) {
        Ok(Value::Object(map)) if status == StatusCode::OK => map,
        _ => Map::new(),
    };
    Reply {
        status,
        headers,
        upstream,
    }
}

pub(super) fn get(path: &str) -> hyper::http::request::Builder {
    Request::builder().uri(path).header("host", "gateway")
}
