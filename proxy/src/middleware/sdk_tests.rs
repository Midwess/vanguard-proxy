//! Vanguard calling a provider built with the SDK: Axum layers decide, Vanguard forwards.
//! The provider declares its middleware with the SDK's rules types and serves it at the
//! declared path.

use super::testing::Provider;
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
use tower::{Layer, Service, ServiceBuilder};
use vanguard_sdk::{
    NamedMiddleware, ReplicaGroupDefinition,
    middleware::{Approve, callback},
};

/// The `auth` middleware as a provider declares it with the SDK.
fn declared() -> NamedMiddleware {
    NamedMiddleware {
        timeout_ms: Some(1_000),
        forward_headers: vec!["authorization".into(), "cookie".into()],
        ..NamedMiddleware::new(
            "auth",
            vec![ReplicaGroupDefinition {
                name: "default".into(),
                priority: 0,
            }],
        )
    }
}

/// Serves `layers` as the SDK's callback at the declared path, beside the provider's own
/// API, on an ephemeral port.
async fn serve<L>(layers: L) -> SocketAddr
where
    L: Layer<Approve>,
    L::Service: Service<axum::extract::Request, Response = Response, Error = std::convert::Infallible>
        + Clone
        + Send
        + Sync
        + 'static,
    <L::Service as Service<axum::extract::Request>>::Future: Send + 'static,
{
    // Replica `r0` of the provider `identity` at the fixture version, as `provider` lists
    // it, verifying with the fixture key.
    let (admin, registration) = crate::hello::testing::sdk_registration(
        "identity",
        crate::fixtures::VERSION,
        "r0",
        &["auth"],
    )
    .await;
    let verifier = vanguard_sdk::HelloVerifier::new(&admin, &registration).unwrap();
    let app = Router::new()
        .route("/api", axum::routing::get(|| async { "provider api" }))
        .nest(&declared().path, callback(&verifier, layers));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let listener = vanguard_sdk::VanguardListener::from_tokio(listener, verifier).unwrap();
    tokio::spawn(vanguard_sdk::serve(listener, app));
    addr
}

/// The provider service `identity`, whose rules provide [`declared`], with one replica at
/// `addr`.
fn provider(addr: SocketAddr) -> Provider {
    let mut identity = Provider::new("identity", "auth", [format!("http://{addr}/")]);
    identity.provides = vec![serde_json::to_value(declared()).unwrap()];
    // Stored rules carry the timeout admin defaults; the SDK sets it here.
    identity.provides[0]["timeout_ms"] = serde_json::json!(1_000);
    identity
}

fn guarded(upstream: &TestUpstream, sdk: SocketAddr) -> Setup {
    Setup::to(base(upstream, "http")).with_chain(&["auth"], vec![provider(sdk)])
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
                let sdk = serve(layers).await;
                let gateway = guarded(&upstream, sdk).gateway();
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
                let sdk = serve(ServiceBuilder::new().layer(cached)).await;
                let gateway = guarded(&upstream, sdk).gateway();
                let reply = send(&gateway, request(&[])).await;
                assert_eq!(reply.status, StatusCode::OK);
                assert_eq!(reply.headers["x-cached"], "yes");
                assert_eq!(reply.body, serde_json::json!({"cached": true}));

                let sdk = serve(ServiceBuilder::new().layer(replacing)).await;
                let gateway = guarded(&upstream, sdk).gateway();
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
        let sdk = serve(ServiceBuilder::new().layer(middleware::from_fn(authenticate))).await;
        guarded(upstream, sdk).gateway()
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
                let sdk = serve(layers).await;
                let mut rows = SnapshotRows {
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
                        readiness_path: None,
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
                    current_versions: vec![crate::middleware::testing::version(
                        "service",
                        serde_json::json!({"middleware": ["auth"]}),
                    )],
                    signing_key: Some(crate::fixtures::signing_key_row()),
                    ..Default::default()
                };
                provider(sdk).add_to(&mut rows);
                let snapshot = Snapshot::compile(rows).unwrap();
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
                    // The provider's callback path is never reachable through Vanguard.
                    let probe = exchange_raw(
                        proxy,
                        "POST /_vanguard/middleware/auth HTTP/1.1\r\nHost: orders.example\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await
                    .unwrap();
                    assert!(probe.starts_with("HTTP/1.1 404"), "{probe}");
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
