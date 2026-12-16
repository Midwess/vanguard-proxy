//! Vanguard calling the SDK's middleware callback: Axum layers decide, Vanguard forwards.

use crate::upstream::{
    forward_tests::{Setup, base, send},
    testing::{Speaks, TestUpstream},
};
use axum::{
    Router,
    extract::Request,
    http::{HeaderValue, StatusCode, header::SET_COOKIE},
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use hyper::body::Bytes;
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::task::LocalSet;
use tower::ServiceBuilder;
use vanguard_postgres::models::middleware_bindings;
use vanguard_sdk::{SigningSecret, middleware::callback};

const SECRET_HEX: &str = "3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c";

/// Serves the SDK's callback router on an ephemeral port.
async fn serve(router: Router) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    addr
}

fn binding(callback: SocketAddr) -> middleware_bindings::Model {
    middleware_bindings::Model {
        service_id: "service".into(),
        callback_url: format!("http://{callback}/"),
        signing_secret: SigningSecret::from_hex(SECRET_HEX).bytes(),
        timeout_ms: 1_000,
        forward_headers: vec!["authorization".into(), "cookie".into()],
    }
}

fn request(headers: &[(&str, &str)]) -> hyper::Request<Bytes> {
    let mut request = hyper::Request::builder()
        .uri("/r/account")
        .header("host", "orders.example");
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    request.body(Bytes::new()).unwrap()
}

mod composition {
    use super::*;

    #[tokio::test]
    async fn layers_run_in_order_and_only_the_approval_forwards() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let order = Arc::new(Mutex::new(Vec::new()));
                let layer = |name: &'static str| {
                    let order = Arc::clone(&order);
                    middleware::from_fn(move |request: Request, next: Next| {
                        let order = Arc::clone(&order);
                        async move {
                            order.lock().unwrap().push(format!("{name} in"));
                            let response = next.run(request).await;
                            order.lock().unwrap().push(format!("{name} out"));
                            response
                        }
                    })
                };
                let layers = ServiceBuilder::new()
                    .layer(layer("first"))
                    .layer(layer("second"));
                let sdk =
                    serve(callback(&SigningSecret::from_hex(SECRET_HEX), layers).unwrap()).await;
                let gateway = Setup {
                    middleware: Some(binding(sdk)),
                    ..Setup::to(base(&upstream, "http"))
                }
                .gateway();
                let reply = send(&gateway, request(&[])).await;
                assert_eq!(reply.status, StatusCode::OK);
                assert_eq!(upstream.observed.requests.get(), 1, "forwarded once");
                assert_eq!(
                    *order.lock().unwrap(),
                    ["first in", "second in", "second out", "first out"]
                );
            })
            .await;
    }

    #[tokio::test]
    async fn a_layers_own_2xx_response_is_returned_without_forwarding() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let cached = middleware::from_fn(|_: Request, _: Next| async {
                    (StatusCode::OK, [("x-cached", "yes")], "{\"cached\":true}").into_response()
                });
                // Calls the next layer but replaces the approval with a fresh response.
                let replacing = middleware::from_fn(|request: Request, next: Next| async move {
                    let approval = next.run(request).await;
                    (approval.status(), "replaced").into_response()
                });
                let sdk = serve(
                    callback(
                        &SigningSecret::from_hex(SECRET_HEX),
                        ServiceBuilder::new().layer(cached),
                    )
                    .unwrap(),
                )
                .await;
                let gateway = Setup {
                    middleware: Some(binding(sdk)),
                    ..Setup::to(base(&upstream, "http"))
                }
                .gateway();
                let reply = send(&gateway, request(&[])).await;
                assert_eq!(reply.status, StatusCode::OK);
                assert_eq!(reply.headers["x-cached"], "yes");
                assert_eq!(reply.body, serde_json::json!({"cached": true}));

                let sdk = serve(
                    callback(
                        &SigningSecret::from_hex(SECRET_HEX),
                        ServiceBuilder::new().layer(replacing),
                    )
                    .unwrap(),
                )
                .await;
                let gateway = Setup {
                    middleware: Some(binding(sdk)),
                    ..Setup::to(base(&upstream, "http"))
                }
                .gateway();
                let reply = send(&gateway, request(&[])).await;
                assert_eq!(reply.status, StatusCode::OK);
                assert_eq!(
                    upstream.observed.requests.get(),
                    0,
                    "only the approval forwards"
                );
            })
            .await;
    }
}

/// An authentication layer in the style of Cosin's bearer and cookie handling.
mod auth {
    use super::*;

    const SESSION_COOKIES: [&str; 2] = ["access", "refresh"];

    fn cookies(request: &Request) -> Vec<(String, String)> {
        request
            .headers()
            .get_all("cookie")
            .iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|value| value.split(';'))
            .filter_map(|pair| pair.trim().split_once('='))
            .map(|(name, value)| (name.to_owned(), value.to_owned()))
            .collect()
    }

    async fn authenticate(mut request: Request, next: Next) -> Response {
        let mut renewed = None;
        let user = if let Some(authorization) = request.headers().get("authorization") {
            // Bearer credentials take precedence; an invalid one never falls back to cookies.
            if authorization != "Bearer valid-token" {
                return (StatusCode::UNAUTHORIZED, "invalid bearer token").into_response();
            }
            "alice"
        } else {
            let jar = cookies(&request);
            let value = |name: &str| jar.iter().find(|(n, _)| n == name).map(|(_, v)| v.as_str());
            match (value("access"), value("refresh")) {
                (Some("valid-access"), _) => "bob",
                // A missing or expired access cookie is renewed from a valid refresh cookie.
                (Some("expired-access") | None, Some("valid-refresh")) => {
                    renewed = Some("access=renewed-access; HttpOnly; Secure; Path=/");
                    "bob"
                }
                _ => return (StatusCode::UNAUTHORIZED, "no valid session").into_response(),
            }
        };
        // Consumed credentials do not reach the upstream; unrelated cookies do.
        let kept: Vec<String> = cookies(&request)
            .into_iter()
            .filter(|(name, _)| !SESSION_COOKIES.contains(&name.as_str()))
            .map(|(name, value)| format!("{name}={value}"))
            .collect();
        let headers = request.headers_mut();
        headers.remove("authorization");
        headers.remove("cookie");
        if !kept.is_empty() {
            headers.insert("cookie", HeaderValue::from_str(&kept.join("; ")).unwrap());
        }
        headers.insert("x-user-id", HeaderValue::from_static(user));
        let mut response = next.run(request).await;
        if let Some(cookie) = renewed {
            response
                .headers_mut()
                .append(SET_COOKIE, HeaderValue::from_static(cookie));
        }
        response
    }

    async fn gateway(upstream: &TestUpstream) -> std::rc::Rc<crate::pipeline::RequestPipeline> {
        let layers = ServiceBuilder::new().layer(middleware::from_fn(authenticate));
        let sdk = serve(callback(&SigningSecret::from_hex(SECRET_HEX), layers).unwrap()).await;
        Setup {
            middleware: Some(binding(sdk)),
            ..Setup::to(base(upstream, "http"))
        }
        .gateway()
    }

    #[tokio::test]
    async fn a_valid_bearer_token_is_consumed_and_replaced_by_identity() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = gateway(&upstream).await;
                let reply = send(
                    &gateway,
                    request(&[
                        ("authorization", "Bearer valid-token"),
                        ("x-user-id", "mallory"),
                    ]),
                )
                .await;
                assert_eq!(reply.status, StatusCode::OK);
                let seen = &reply.body["headers"];
                assert_eq!(seen["x-user-id"], "alice", "the client's value is replaced");
                assert!(seen.get("authorization").is_none(), "{seen}");
            })
            .await;
    }

    #[tokio::test]
    async fn an_invalid_bearer_token_is_rejected_without_cookie_fallback() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = gateway(&upstream).await;
                let reply = send(
                    &gateway,
                    request(&[
                        ("authorization", "Bearer forged"),
                        ("cookie", "access=valid-access"),
                    ]),
                )
                .await;
                assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
                let reply = send(&gateway, request(&[])).await;
                assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
                assert_eq!(upstream.observed.requests.get(), 0);
            })
            .await;
    }

    #[tokio::test]
    async fn an_expired_session_is_renewed_and_unrelated_cookies_are_kept() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let gateway = gateway(&upstream).await;
                let reply = send(
                    &gateway,
                    request(&[(
                        "cookie",
                        "theme=dark; access=expired-access; refresh=valid-refresh",
                    )]),
                )
                .await;
                assert_eq!(reply.status, StatusCode::OK);
                assert_eq!(
                    reply.headers["set-cookie"],
                    "access=renewed-access; HttpOnly; Secure; Path=/"
                );
                let seen = &reply.body["headers"];
                assert_eq!(seen["cookie"], "theme=dark");
                assert_eq!(seen["x-user-id"], "bob");
                assert_eq!(upstream.observed.requests.get(), 1);
            })
            .await;
    }
}

mod listener {
    use super::*;
    use crate::{Gateway, ProxyConfig, routing::Snapshot, tests::exchange_raw};
    use vanguard_postgres::{
        models::{replica_group_memberships, replica_groups, replicas, routes},
        routing::SnapshotRows,
    };

    #[tokio::test]
    async fn the_listener_forwards_approved_requests_once_and_answers_rejections() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let layers = ServiceBuilder::new().layer(middleware::from_fn(
                    |request: Request, next: Next| async move {
                        if request.headers().get("authorization").is_none() {
                            return (StatusCode::UNAUTHORIZED, "sign in").into_response();
                        }
                        next.run(request).await
                    },
                ));
                let sdk =
                    serve(callback(&SigningSecret::from_hex(SECRET_HEX), layers).unwrap()).await;
                let snapshot = Snapshot::compile(SnapshotRows {
                    revision: 1,
                    services: vec![crate::fixtures::service()],
                    routes: vec![routes::Model {
                        id: "sdk-route".into(),
                        name: "sdk-route".into(),
                        path_prefix: Some("/account".into()),
                        ..crate::fixtures::route()
                    }],
                    replica_groups: vec![replica_groups::Model {
                        id: "g".into(),
                        service_id: "service".into(),
                        route_id: "sdk-route".into(),
                        name: "g".into(),
                        priority: 0,
                    }],
                    replicas: vec![replicas::Model {
                        service_id: "service".into(),
                        id: "replica".into(),
                        ip: None,
                        url: format!("http://{}/", upstream.addr),
                        weight: 1,
                        ..crate::fixtures::replica()
                    }],
                    memberships: vec![replica_group_memberships::Model {
                        service_id: "service".into(),
                        replica_id: "replica".into(),
                        replica_group_id: "g".into(),
                    }],
                    middleware: vec![binding(sdk)],
                    ..Default::default()
                })
                .unwrap();
                let config = ProxyConfig {
                    proxy_addr: ([127, 0, 0, 1], 0).into(),
                    admin_addr: None,
                    ..ProxyConfig::default()
                };
                let gateway = Gateway::bind(&config).await.unwrap();
                let proxy = gateway.proxy_addr().unwrap();
                let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
                let probe = async {
                    let approved = exchange_raw(
                        proxy,
                        "GET /account HTTP/1.1\r\nHost: orders.example\r\nAuthorization: Bearer t\r\nConnection: close\r\n\r\n",
                    )
                    .await
                    .unwrap();
                    assert!(approved.starts_with("HTTP/1.1 200"), "{approved}");
                    let rejected = exchange_raw(
                        proxy,
                        "GET /account HTTP/1.1\r\nHost: orders.example\r\nConnection: close\r\n\r\n",
                    )
                    .await
                    .unwrap();
                    assert!(rejected.starts_with("HTTP/1.1 401"), "{rejected}");
                    assert!(rejected.ends_with("sign in"), "{rejected}");
                    let _ = stop.send(());
                };
                let serve = gateway.serve(snapshot, Default::default(), None, async {
                    let _ = stopped.await;
                    Ok(())
                });
                let (served, ()) = tokio::time::timeout(Duration::from_secs(10), async {
                    tokio::join!(serve, probe)
                })
                .await
                .unwrap();
                served.unwrap();
                assert_eq!(upstream.observed.requests.get(), 1);
            })
            .await;
    }
}
