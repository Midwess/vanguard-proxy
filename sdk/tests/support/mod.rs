//! A fake admin API serving `/proxy-instances`, and small upstreams standing in for
//! proxy instances.
#![allow(dead_code)]

use axum::{
    Router,
    extract::State,
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use serde_json::{Value, json};
use std::{
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::net::TcpListener;
use vanguard_sdk::DirectoryOptions;

#[derive(Default)]
pub struct AdminState {
    pub instances: Mutex<Vec<Value>>,
    pub failing: AtomicBool,
    pub requests: AtomicUsize,
    pub not_modified: AtomicUsize,
}

pub struct FakeAdmin {
    pub url: String,
    pub state: Arc<AdminState>,
}

impl FakeAdmin {
    pub async fn start(instances: Vec<Value>) -> Self {
        let state = Arc::new(AdminState {
            instances: Mutex::new(instances),
            ..AdminState::default()
        });
        let app = Router::new()
            .route("/proxy-instances", get(list))
            .with_state(Arc::clone(&state));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await });
        Self { url, state }
    }

    pub fn requests(&self) -> usize {
        self.state.requests.load(Ordering::SeqCst)
    }

    pub fn set(&self, instances: Vec<Value>) {
        *self.state.instances.lock().unwrap() = instances;
    }
}

async fn list(State(state): State<Arc<AdminState>>, headers: HeaderMap) -> Response {
    state.requests.fetch_add(1, Ordering::SeqCst);
    if state.failing.load(Ordering::SeqCst) {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    let body = json!({"data": *state.instances.lock().unwrap()}).to_string();
    let tag = format!(
        "\"{:x}\"",
        body.len() * 31 + body.bytes().map(usize::from).sum::<usize>()
    );
    if headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
        == Some(tag.as_str())
    {
        state.not_modified.fetch_add(1, Ordering::SeqCst);
        return (StatusCode::NOT_MODIFIED, [(header::ETAG, tag)]).into_response();
    }
    (
        [
            (header::ETAG, tag),
            (header::CONTENT_TYPE, "application/json".to_owned()),
        ],
        body,
    )
        .into_response()
}

pub fn instance(id: &str, region: &str, address: SocketAddr) -> Value {
    json!({
        "id": id,
        "region": region,
        "address": address.ip().to_string(),
        "http_port": address.port(),
        "https_port": null,
        "started_at": "2026-12-15T00:00:00+00:00",
    })
}

/// Options with short intervals, for tests that wait on refreshes.
pub fn options(region: Option<&str>) -> DirectoryOptions {
    DirectoryOptions {
        region: region.map(str::to_owned),
        refresh_interval: Duration::from_millis(200),
        retry_spacing: Duration::from_millis(50),
        max_backoff: Duration::from_millis(200),
        skip_for: Duration::from_secs(5),
        ..DirectoryOptions::default()
    }
}

/// An address nothing listens on: connections to it are refused.
pub async fn refusing_address() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap()
}

/// An HTTP server that answers every request with its name, counting requests.
pub async fn named_server(name: &'static str) -> (SocketAddr, Arc<AtomicUsize>) {
    let served = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&served);
    let app = Router::new().fallback(move |body: String| {
        let counter = Arc::clone(&counter);
        async move {
            counter.fetch_add(1, Ordering::SeqCst);
            ([("x-server", name)], format!("{name}:{body}"))
        }
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await });
    (addr, served)
}
