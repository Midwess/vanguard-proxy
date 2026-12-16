//! Cross-check: Vanguard signs through the real pipeline, and `vanguard-sdk`'s verifier,
//! built from a registration the way an app builds it, accepts exactly those requests.

use super::testing::sdk_verifier;
use crate::{
    middleware::testing::declaration,
    pipeline::{exchange::Client, log::take_records},
    routing::Listener,
    tests::exchange_raw,
    upstream::forward_tests::{Setup, send_from},
};
use axum::{
    Extension, Router,
    extract::Request,
    http::{HeaderMap, HeaderValue},
    middleware::{self, Next},
};
use hyper::{StatusCode, body::Bytes};
use serde_json::{Value, json};
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
};
use tokio::task::LocalSet;
use tower::ServiceBuilder;
use vanguard_sdk::{GatewayVerifier, SignatureError, VerifiedGatewayRequest, middleware::callback};

/// An app built with the SDK: `/r/items` behind the verifier's layer, and the callback
/// for `auth`, which sets `x-user-id: u-42`. It is replica `replica` of `service` at the
/// fixture version, as the test gateway's snapshot names it, and records every signature
/// it receives.
struct App {
    addr: SocketAddr,
    verifier: GatewayVerifier,
    signatures: Arc<Mutex<Vec<String>>>,
}

impl App {
    async fn start() -> Self {
        let verifier =
            sdk_verifier("service", crate::fixtures::VERSION, "replica", &["auth"]).await;
        let signatures = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&signatures);
        let record = middleware::from_fn(move |request: Request, next: Next| {
            let seen = Arc::clone(&seen);
            async move {
                for value in request.headers().get_all("vanguard-signature") {
                    seen.lock()
                        .unwrap()
                        .push(value.to_str().unwrap().to_owned());
                }
                next.run(request).await
            }
        });
        let identify = middleware::from_fn(|mut request: Request, next: Next| async move {
            request
                .headers_mut()
                .insert("x-user-id", HeaderValue::from_static("u-42"));
            next.run(request).await
        });
        let app = Router::new()
            .route("/r/items", axum::routing::get(echo))
            .layer(verifier.layer())
            .nest(
                "/_vanguard/middleware/auth",
                callback(&verifier, ServiceBuilder::new().layer(identify)),
            )
            .layer(record);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            addr,
            verifier,
            signatures,
        }
    }

    fn signatures(&self) -> Vec<String> {
        self.signatures.lock().unwrap().clone()
    }

    /// Sends a raw HTTP/1.1 request straight to the app and returns its status.
    async fn direct(&self, method: &str, path: &str, signature: &str, body: &str) -> u16 {
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nx-user-id: u-42\r\nContent-Type: application/json\r\nContent-Length: {}\r\nvanguard-signature: {signature}\r\nConnection: close\r\n\r\n{body}",
            self.addr,
            body.len()
        );
        let reply = exchange_raw(self.addr, &request).await.unwrap();
        reply
            .split(' ')
            .nth(1)
            .and_then(|status| status.parse().ok())
            .unwrap_or(0)
    }
}

/// What the handler saw, as JSON.
async fn echo(
    Extension(verified): Extension<VerifiedGatewayRequest>,
    headers: HeaderMap,
) -> String {
    json!({
        "service": verified.service,
        "version": verified.version,
        "route": verified.route(),
        "listener": verified.listener,
        "client_ip": verified.client_ip,
        "request_id": verified.request_id,
        "hop": verified.hop,
        "signed_headers": verified
            .signed_headers
            .iter()
            .map(|name| name.as_str())
            .collect::<Vec<_>>(),
        "x-user-id": headers.get("x-user-id").and_then(|value| value.to_str().ok()),
    })
    .to_string()
}

fn tls_client() -> Client {
    Client {
        peer: "203.0.113.7".parse().unwrap(),
        listener: Listener::ProxyTls,
    }
}

fn get_items() -> hyper::Request<Bytes> {
    hyper::Request::builder()
        .uri("/r/items")
        .header("host", "client.example")
        .body(Bytes::new())
        .unwrap()
}

/// Forwards one request through a gateway whose replica is `url`, an [`App`], and checks
/// that the app saw what Vanguard logged.
async fn forwarded_through(url: String) -> Value {
    let gateway = Setup::to(url).gateway();
    take_records();
    let reply = send_from(&gateway, get_items(), tls_client()).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    let record = take_records().pop().expect("a completion record");
    let seen = &reply.body;
    assert_eq!(seen["service"], "service");
    assert_eq!(seen["version"], crate::fixtures::VERSION);
    assert_eq!(seen["route"], record["route"]);
    assert_eq!(seen["route"], "route");
    assert_eq!(seen["listener"], "proxy_tls");
    assert_eq!(seen["client_ip"], record["client_ip"]);
    assert_eq!(seen["client_ip"], "203.0.113.7");
    assert_eq!(seen["request_id"], record["request_id"]);
    assert_eq!(seen["hop"], 0);
    reply.body
}

mod forward {
    use super::*;

    #[tokio::test]
    async fn an_http1_forward_verifies_and_a_moved_replay_does_not() {
        LocalSet::new()
            .run_until(async {
                let app = App::start().await;
                forwarded_through(format!("http://{}/", app.addr)).await;
                let signature = app.signatures().pop().unwrap();
                // The same signature, straight to the app: accepted as it was signed
                // (no replay cache), refused for another path.
                assert_eq!(app.direct("GET", "/r/items", &signature, "").await, 200);
                assert_eq!(
                    app.direct("GET", "/r/items?all=1", &signature, "").await,
                    401
                );
                // Nothing reaches the handler unsigned.
                let unsigned = format!(
                    "GET /r/items HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
                    app.addr
                );
                let reply = exchange_raw(app.addr, &unsigned).await.unwrap();
                assert!(reply.starts_with("HTTP/1.1 401"), "{reply}");
            })
            .await;
    }

    #[tokio::test]
    async fn an_http2_forward_verifies() {
        LocalSet::new()
            .run_until(async {
                let app = App::start().await;
                forwarded_through(format!("grpc://{}/", app.addr)).await;
                assert_eq!(app.signatures().len(), 1);
            })
            .await;
    }
}

mod callbacks {
    use super::*;

    /// The service provides `auth` itself and calls it on its own route, so one replica
    /// receives both hops: the signatures differ only in their entry point.
    fn guarded(app: &App) -> Setup {
        Setup {
            provides: vec![declaration("auth", 1_000, &["authorization"])],
            ..Setup::to(format!("http://{}/", app.addr)).with_chain(&["auth"], Vec::new())
        }
    }

    #[tokio::test]
    async fn the_sdk_callback_approves_and_the_forward_carries_what_it_set() {
        LocalSet::new()
            .run_until(async {
                let app = App::start().await;
                let gateway = guarded(&app).gateway();
                // The client tries to supply and to remove the identity header.
                let request = hyper::Request::builder()
                    .uri("/r/items")
                    .header("host", "client.example")
                    .header("connection", "x-user-id")
                    .header("x-user-id", "admin")
                    .body(Bytes::new())
                    .unwrap();
                let reply = send_from(&gateway, request, tls_client()).await;
                assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
                assert_eq!(reply.body["x-user-id"], "u-42");
                assert_eq!(reply.body["signed_headers"], json!(["x-user-id"]));
                assert_eq!(reply.body["hop"], 1);
                let signatures = app.signatures();
                assert_eq!(signatures.len(), 2, "{signatures:?}");
                assert!(signatures[0].contains(";a=0;") && signatures[0].contains(";m=auth;"));
                assert!(signatures[1].contains(";a=1;") && signatures[1].contains(";rt=route;"));
            })
            .await;
    }

    #[tokio::test]
    async fn a_signature_opens_only_its_own_entry_point() {
        LocalSet::new()
            .run_until(async {
                let app = App::start().await;
                let gateway = guarded(&app).gateway();
                let reply = send_from(&gateway, get_items(), tls_client()).await;
                assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
                let signatures = app.signatures();
                let (callback_signature, forward_signature) = (&signatures[0], &signatures[1]);
                let parts = |path: &str, method: &str, signature: &str| {
                    hyper::Request::builder()
                        .method(method)
                        .uri(path)
                        .header("host", app.addr.to_string())
                        .header("x-user-id", "u-42")
                        .header("vanguard-signature", signature)
                        .body(())
                        .unwrap()
                        .into_parts()
                        .0
                };
                // A forward's signature at the callback router.
                let at_callback = parts("/_vanguard/middleware/auth", "POST", forward_signature);
                assert_eq!(
                    app.verifier
                        .verify_callback(&at_callback, b"{}")
                        .await
                        .unwrap_err(),
                    SignatureError::NotACallback("route".into())
                );
                assert_eq!(
                    app.direct(
                        "POST",
                        "/_vanguard/middleware/auth",
                        forward_signature,
                        "{}"
                    )
                    .await,
                    401
                );
                // A callback's signature at the upstream layer.
                let at_upstream = parts("/r/items", "GET", callback_signature);
                assert_eq!(
                    app.verifier.verify(&at_upstream).await.unwrap_err(),
                    SignatureError::NotAForward("auth".into())
                );
                assert_eq!(
                    app.direct("GET", "/r/items", callback_signature, "").await,
                    401
                );
            })
            .await;
    }
}
