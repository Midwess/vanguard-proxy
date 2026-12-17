//! Cross-check: Vanguard opens connections through the real pipeline, and `vanguard-sdk`,
//! serving with a verifier built from a registration the way an app builds it, accepts
//! exactly the connections meant for it.

use super::testing::sdk_registration;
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
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::task::LocalSet;
use tower::ServiceBuilder;
use vanguard_sdk::{ConnectionHello, HelloVerifier, middleware::callback};

/// An app built with the SDK and served with `vanguard_sdk::serve`: `/r/items` echoes what
/// it saw, `POST /r/charge` counts the request and then panics, and the callback for
/// `auth` sets `x-user-id: u-42`. It is replica `replica` of `service` at `version`.
struct App {
    addr: SocketAddr,
    charges: Arc<AtomicUsize>,
}

impl App {
    /// The replica the test gateway's snapshot names, at the fixture version.
    async fn start() -> Self {
        Self::registered_at(crate::fixtures::VERSION).await
    }

    async fn registered_at(version: &str) -> Self {
        Self::registered_as(version, "replica").await
    }

    async fn registered_as(version: &str, replica: &str) -> Self {
        let (admin, registration) = sdk_registration("service", version, replica, &["auth"]).await;
        let verifier = HelloVerifier::new(&admin, &registration).unwrap();
        let identify = middleware::from_fn(|mut request: Request, next: Next| async move {
            request
                .headers_mut()
                .insert("x-user-id", HeaderValue::from_static("u-42"));
            next.run(request).await
        });
        let charges = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&charges);
        let charge = move |_: Bytes| async move {
            counted.fetch_add(1, Ordering::SeqCst);
            panic!("the handler failed after charging");
            #[allow(unreachable_code)]
            ""
        };
        let app = Router::new()
            .route("/r/items", axum::routing::get(echo))
            .route("/r/charge", axum::routing::post(charge))
            .nest(
                "/_vanguard/middleware/auth",
                callback(&verifier, ServiceBuilder::new().layer(identify)),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let listener = vanguard_sdk::VanguardListener::from_tokio(listener, verifier).unwrap();
        tokio::spawn(vanguard_sdk::serve(listener, app));
        Self { addr, charges }
    }
}

/// What the handler saw, as JSON.
async fn echo(Extension(hello): Extension<ConnectionHello>, headers: HeaderMap) -> String {
    let header = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
    json!({
        "service": hello.service(),
        "version": hello.version(),
        "replica": hello.replica_id(),
        "gateway": hello.gateway(),
        "route": header("vanguard-route"),
        "listener": header("vanguard-listener"),
        "client_ip": header("vanguard-client-ip"),
        "request_id": header("vanguard-request-id"),
        "x-user-id": header("x-user-id"),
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
        .header("vanguard-route", "forged")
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
    assert_eq!(seen["replica"], "replica");
    assert_eq!(seen["route"], record["route"]);
    assert_eq!(seen["route"], "route");
    assert_eq!(seen["listener"], "proxy_tls");
    assert_eq!(seen["client_ip"], record["client_ip"]);
    assert_eq!(seen["client_ip"], "203.0.113.7");
    assert_eq!(seen["request_id"], record["request_id"]);
    reply.body
}

mod forward {
    use super::*;

    #[tokio::test]
    async fn an_http1_forward_is_accepted_and_a_direct_connection_is_not() {
        LocalSet::new()
            .run_until(async {
                let app = App::start().await;
                forwarded_through(format!("http://{}/", app.addr)).await;
                // Straight to the app: no hello, so the connection is refused unanswered.
                let direct = format!(
                    "GET /r/items HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
                    app.addr
                );
                let reply = exchange_raw(app.addr, &direct).await.unwrap_or_default();
                let refusal = crate::hello::testing::refusal(2);
                assert_eq!(reply.as_bytes(), refusal, "{reply:?}");
            })
            .await;
    }

    #[tokio::test]
    async fn an_h2c_forward_is_accepted() {
        LocalSet::new()
            .run_until(async {
                let app = App::start().await;
                forwarded_through(format!("grpc://{}/", app.addr)).await;
            })
            .await;
    }

    #[tokio::test]
    async fn requests_share_the_connection_their_hello_opened() {
        LocalSet::new()
            .run_until(async {
                let app = App::start().await;
                let gateway = Setup::to(format!("http://{}/", app.addr)).gateway();
                let mut gateways = Vec::new();
                for _ in 0..3 {
                    let reply = send_from(&gateway, get_items(), tls_client()).await;
                    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
                    gateways.push(reply.body["gateway"].clone());
                }
                assert!(
                    gateways.windows(2).all(|pair| pair[0] == pair[1]),
                    "one pooled connection: {gateways:?}"
                );
            })
            .await;
    }

    #[tokio::test]
    async fn a_replica_of_another_version_closes_the_connection() {
        LocalSet::new()
            .run_until(async {
                // Registered as 2.0.0, while the gateway routes under the fixture version.
                let app = App::registered_at("2.0.0").await;
                let gateway = Setup::to(format!("http://{}/", app.addr)).gateway();
                let reply = send_from(&gateway, get_items(), tls_client()).await;
                assert_eq!(reply.status, StatusCode::BAD_GATEWAY, "{}", reply.body);
            })
            .await;
    }

    #[tokio::test]
    async fn a_hello_the_sdk_refuses_is_retried_on_another_replica() {
        LocalSet::new()
            .run_until(async {
                for scheme in ["http", "grpc"] {
                    let app = App::start().await;
                    // Serves another version as another replica: every hello is refused.
                    let refusing = App::registered_at("2.0.0").await;
                    let gateway = Setup {
                        other_replicas: vec![(
                            "other".into(),
                            format!("{scheme}://{}/", refusing.addr),
                        )],
                        ..Setup::to(format!("{scheme}://{}/", app.addr))
                    }
                    .gateway();
                    for _ in 0..4 {
                        let reply = send_from(&gateway, get_items(), tls_client()).await;
                        assert_eq!(reply.status, StatusCode::OK, "{scheme}: {}", reply.body);
                        assert_eq!(reply.body["replica"], "replica");
                    }
                }
            })
            .await;
    }

    #[tokio::test]
    async fn a_handler_that_fails_after_reading_a_post_is_not_replayed() {
        LocalSet::new()
            .run_until(async {
                for scheme in ["http", "grpc"] {
                    // Both replicas fail after reading the request, each on the new
                    // connection it got.
                    let app = App::start().await;
                    let other = App::registered_as(crate::fixtures::VERSION, "other").await;
                    let gateway = Setup {
                        other_replicas: vec![(
                            "other".into(),
                            format!("{scheme}://{}/", other.addr),
                        )],
                        ..Setup::to(format!("{scheme}://{}/", app.addr))
                    }
                    .gateway();
                    let charge = hyper::Request::builder()
                        .method("POST")
                        .uri("/r/charge")
                        .header("host", "client.example")
                        .body(Bytes::from_static(b"{\"amount\":100}"))
                        .unwrap();
                    let reply = send_from(&gateway, charge, tls_client()).await;
                    assert_eq!(reply.status, StatusCode::BAD_GATEWAY, "{scheme}");
                    let charges =
                        app.charges.load(Ordering::SeqCst) + other.charges.load(Ordering::SeqCst);
                    assert_eq!(charges, 1, "{scheme}: the charge was replayed");
                    for replica in [app.addr, other.addr] {
                        assert_eq!(
                            crate::upstream::forward_tests::failures(&gateway, replica),
                            0,
                            "{scheme}"
                        );
                    }
                }
            })
            .await;
    }
}

mod callbacks {
    use super::*;

    #[tokio::test]
    async fn the_sdk_callback_approves_and_the_forward_carries_what_it_set() {
        LocalSet::new()
            .run_until(async {
                let app = App::start().await;
                // The service provides `auth` itself and calls it on its own route.
                let gateway = Setup {
                    provides: vec![declaration("auth", 1_000, &["authorization"])],
                    ..Setup::to(format!("http://{}/", app.addr)).with_chain(&["auth"], Vec::new())
                }
                .gateway();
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
                assert_eq!(reply.body["route"], "route");
            })
            .await;
    }
}
