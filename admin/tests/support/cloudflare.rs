//! A fake of the Cloudflare API calls the issuer makes. With a challtestsrv URL, TXT
//! records are also published there, so Pebble can validate DNS-01 against them.

use http_body_util::{BodyExt, Full};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    convert::Infallible,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::net::TcpListener;

pub const TOKEN: &str = "test-cloudflare-token";

#[derive(Default)]
pub struct FakeState {
    /// `(id, name)` of each zone.
    pub zones: Vec<(String, String)>,
    /// Record ID to `(name, content)`.
    pub records: Mutex<BTreeMap<String, (String, String)>>,
    pub created: AtomicUsize,
    pub deleted: AtomicUsize,
    pub unauthorized: AtomicUsize,
    next_id: AtomicUsize,
    challtestsrv: Option<String>,
}

pub struct FakeCloudflare {
    pub url: String,
    pub state: Arc<FakeState>,
}

impl FakeCloudflare {
    pub async fn start(zones: &[&str], challtestsrv: Option<&str>) -> Self {
        let state = Arc::new(FakeState {
            zones: zones
                .iter()
                .enumerate()
                .map(|(index, name)| (format!("zone-{index}"), (*name).to_owned()))
                .collect(),
            challtestsrv: challtestsrv.map(str::to_owned),
            ..FakeState::default()
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let shared = Arc::clone(&state);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let state = Arc::clone(&shared);
                tokio::spawn(async move {
                    let service = service_fn(move |request| {
                        let state = Arc::clone(&state);
                        async move { Ok::<_, Infallible>(handle(&state, request).await) }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        Self { url, state }
    }

    pub fn records(&self) -> Vec<(String, String)> {
        self.state
            .records
            .lock()
            .unwrap()
            .values()
            .cloned()
            .collect()
    }
}

fn reply(status: StatusCode, body: Value) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(Bytes::from(body.to_string())));
    *response.status_mut() = status;
    response
}

fn ok(result: Value) -> Response<Full<Bytes>> {
    reply(
        StatusCode::OK,
        json!({"success": true, "errors": [], "result": result}),
    )
}

fn error(status: StatusCode, code: i64, message: &str) -> Response<Full<Bytes>> {
    reply(
        status,
        json!({"success": false, "errors": [{"code": code, "message": message}], "result": null}),
    )
}

fn query<'a>(request: &'a Request<Incoming>, name: &str) -> Option<&'a str> {
    request
        .uri()
        .query()?
        .split('&')
        .find_map(|pair| pair.strip_prefix(&format!("{name}=")))
}

async fn handle(state: &FakeState, request: Request<Incoming>) -> Response<Full<Bytes>> {
    let authorized = request
        .headers()
        .get("authorization")
        .is_some_and(|value| value == format!("Bearer {TOKEN}").as_str());
    if !authorized {
        state.unauthorized.fetch_add(1, Ordering::SeqCst);
        return error(StatusCode::FORBIDDEN, 10000, "Authentication error");
    }
    let path: Vec<String> = request
        .uri()
        .path()
        .trim_start_matches('/')
        .split('/')
        .map(str::to_owned)
        .collect();
    let path: Vec<&str> = path.iter().map(String::as_str).collect();
    let method = request.method().clone();
    match (method, path.as_slice()) {
        (Method::GET, ["zones"]) => {
            let name = query(&request, "name").unwrap_or_default();
            let zones: Vec<Value> = state
                .zones
                .iter()
                .filter(|(_, zone)| zone == name)
                .map(|(id, zone)| json!({"id": id, "name": zone}))
                .collect();
            ok(Value::Array(zones))
        }
        (_, ["zones", zone, ..]) if !state.zones.iter().any(|(id, _)| id == zone) => {
            error(StatusCode::NOT_FOUND, 7003, "Could not route to zone")
        }
        (Method::GET, ["zones", _, "dns_records"]) => {
            let name = query(&request, "name").unwrap_or_default().to_owned();
            let records: Vec<Value> = state
                .records
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, (record, _))| *record == name)
                .map(|(id, _)| json!({"id": id}))
                .collect();
            ok(Value::Array(records))
        }
        (Method::POST, ["zones", _, "dns_records"]) => {
            let body = request.into_body().collect().await.unwrap().to_bytes();
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["type"], "TXT");
            let (name, content) = (
                body["name"].as_str().unwrap().to_owned(),
                body["content"].as_str().unwrap().to_owned(),
            );
            let id = format!("record-{}", state.next_id.fetch_add(1, Ordering::SeqCst));
            state
                .records
                .lock()
                .unwrap()
                .insert(id.clone(), (name.clone(), content.clone()));
            state.created.fetch_add(1, Ordering::SeqCst);
            publish(state, &name).await;
            ok(json!({"id": id, "type": "TXT", "name": name, "content": content}))
        }
        (Method::DELETE, ["zones", _, "dns_records", id]) => {
            let removed = state.records.lock().unwrap().remove(*id);
            match removed {
                Some((name, _)) => {
                    state.deleted.fetch_add(1, Ordering::SeqCst);
                    publish(state, &name).await;
                    ok(json!({"id": id}))
                }
                None => error(StatusCode::NOT_FOUND, 81044, "Record does not exist"),
            }
        }
        _ => error(StatusCode::NOT_FOUND, 7000, "No route for that URI"),
    }
}

/// Mirrors the TXT values named `name` into challtestsrv.
async fn publish(state: &FakeState, name: &str) {
    let Some(base) = &state.challtestsrv else {
        return;
    };
    let host = format!("{name}.");
    post(base, "/clear-txt", json!({"host": host})).await;
    let values: Vec<String> = state
        .records
        .lock()
        .unwrap()
        .values()
        .filter(|(record, _)| record == name)
        .map(|(_, content)| content.clone())
        .collect();
    for value in values {
        post(base, "/set-txt", json!({"host": host, "value": value})).await;
    }
}

async fn post(base: &str, path: &str, body: Value) {
    let stream = tokio::net::TcpStream::connect(base.trim_start_matches("http://"))
        .await
        .expect("challtestsrv reachable");
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(connection);
    let request = Request::post(path)
        .header("host", "challtestsrv")
        .body(Full::new(Bytes::from(body.to_string())))
        .unwrap();
    let response = sender.send_request(request).await.unwrap();
    assert!(response.status().is_success(), "challtestsrv {path}");
}
