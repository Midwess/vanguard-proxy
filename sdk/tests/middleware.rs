//! The named middleware callback route, served with `vanguard_sdk::serve` and driven
//! over connections that open with a hello, as Vanguard sends callbacks.

mod support;

use axum::{
    Extension, Router,
    extract::Request,
    http::{HeaderValue, StatusCode, header::SET_COOKIE},
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};
use std::net::SocketAddr;
use support::{SigningAdmin, TestSigner, through_hello};
use tower::ServiceBuilder;
use vanguard_sdk::{
    ConnectionHello, HelloVerifier, NamedMiddleware, ReplicaGroupDefinition,
    middleware::{GatewayContext, callback},
};

/// A verifier for replica `identity-1` of `identity@1.0.0`, which provides `auth` and
/// `audit`, and of `orders@1.8.0` on the same instance, which provides nothing; built
/// from registrations with the RFC 8032 key.
async fn verifier() -> HelloVerifier {
    let admin = SigningAdmin::start(vec![TestSigner::rfc8032().published()]).await;
    let identity = admin
        .hello_verifier("identity", "1.0.0", "identity-1", &["auth", "audit"])
        .await;
    let (_, orders) = admin.register("orders", "1.8.0", "identity-1", &[]).await;
    identity.with_registration(&orders).unwrap()
}

fn metadata() -> Value {
    json!({
        "method": "GET",
        "authority": "orders.example",
        "path": "/orders/7?verbose=1",
        "headers": {"authorization": ["Bearer good"], "cookie": ["session=old"]},
        "client_ip": "192.0.2.10",
        "service": "orders",
        "route": "orders-read",
        "request_id": "0123456789abcdef0123456789abcdef",
        "middleware": "auth",
    })
}

/// Serves `app` the way a provider does and returns its address.
async fn serving(app: Router, verifier: HelloVerifier) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let listener = vanguard_sdk::VanguardListener::from_tokio(listener, verifier).unwrap();
    tokio::spawn(vanguard_sdk::serve(listener, app));
    addr
}

/// Posts `body` to `path` on a connection Vanguard opened for `service`.
async fn post_as(addr: SocketAddr, service: &str, path: &str, body: &Value) -> (StatusCode, Value) {
    let request = hyper::Request::post(path)
        .header("host", addr.to_string())
        .header("content-type", "application/json")
        .body(body.to_string())
        .unwrap();
    let (status, bytes) =
        through_hello(addr, &TestSigner::rfc8032(), service, "identity-1", request)
            .await
            .expect("an answer");
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

/// Serves `router` at `/` with [`verifier`] and posts `body` as a callback to
/// `identity@1.0.0`.
async fn decision(router: Router, body: &Value) -> (StatusCode, Value) {
    let addr = serving(router, verifier().await).await;
    post_as(addr, "identity@1.0.0", "/", body).await
}

async fn pass(request: Request, next: Next) -> Response {
    next.run(request).await
}

#[tokio::test]
async fn an_approving_chain_returns_an_approval() {
    let router = callback(
        &verifier().await,
        ServiceBuilder::new().layer(middleware::from_fn(pass)),
    );
    let (status, decision) = decision(router, &metadata()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(decision["decision"], "approve");
    assert_eq!(
        decision["request_headers"],
        json!({"set": {}, "remove": []})
    );
}

#[tokio::test]
async fn the_router_answers_at_the_declared_path() {
    let auth = NamedMiddleware::new(
        "auth",
        vec![ReplicaGroupDefinition {
            name: "default".into(),
            priority: 0,
        }],
    );
    assert_eq!(auth.path, "/_vanguard/middleware/auth");
    let verifier = verifier().await;
    let api = Router::new().route("/orders", axum::routing::get(|| async { "orders" }));
    let app = api.nest(
        &auth.path,
        callback(
            &verifier,
            ServiceBuilder::new().layer(middleware::from_fn(pass)),
        ),
    );
    let addr = serving(app, verifier).await;
    let (status, decision) = post_as(
        addr,
        "identity@1.0.0",
        "/_vanguard/middleware/auth",
        &metadata(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(decision["decision"], "approve");
    let (status, _) = post_as(
        addr,
        "identity@1.0.0",
        "/_vanguard/middleware/audit",
        &metadata(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn malformed_callbacks_never_run_the_layers() {
    let ran = std::sync::Arc::new(std::sync::Mutex::new(0));
    let counter = std::sync::Arc::clone(&ran);
    let counting = middleware::from_fn(move |request: Request, next: Next| {
        let counter = std::sync::Arc::clone(&counter);
        async move {
            *counter.lock().unwrap() += 1;
            next.run(request).await
        }
    });
    let router = callback(&verifier().await, ServiceBuilder::new().layer(counting));
    let mut missing = metadata();
    missing.as_object_mut().unwrap().remove("middleware");
    for body in [json!("not metadata"), missing] {
        let (status, _) = decision(router.clone(), &body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    }
    assert_eq!(*ran.lock().unwrap(), 0);
}

async fn authorize(mut request: Request, next: Next) -> Response {
    let context = request
        .extensions()
        .get::<GatewayContext>()
        .cloned()
        .unwrap();
    assert_eq!(context.service, "orders");
    assert_eq!(context.middleware, "auth");
    assert_eq!(context.client_ip.to_string(), "192.0.2.10");
    if request.headers()["authorization"] != "Bearer good" {
        return (StatusCode::UNAUTHORIZED, "no").into_response();
    }
    request.headers_mut().remove("authorization");
    request
        .headers_mut()
        .insert("x-user-id", HeaderValue::from_static("42"));
    let mut response = next.run(request).await;
    response
        .headers_mut()
        .append(SET_COOKIE, HeaderValue::from_static("session=new"));
    response
}

async fn audit(
    Extension(context): Extension<GatewayContext>,
    request: Request,
    next: Next,
) -> Response {
    let mut response = next.run(request).await;
    response.headers_mut().insert(
        "x-audited",
        HeaderValue::from_str(&context.request_id).unwrap(),
    );
    response
}

#[tokio::test]
async fn layers_edit_the_request_and_decorate_the_approval() {
    let layers = ServiceBuilder::new()
        .layer(middleware::from_fn(authorize))
        .layer(middleware::from_fn(audit));
    let router = callback(&verifier().await, layers);
    let (status, decision) = decision(router, &metadata()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(decision["decision"], "approve", "{decision}");
    assert_eq!(
        decision["request_headers"]["set"],
        json!({"x-user-id": ["42"]})
    );
    assert_eq!(
        decision["request_headers"]["remove"],
        json!(["authorization"])
    );
    assert_eq!(
        decision["response_headers"],
        json!({"set-cookie": ["session=new"], "x-audited": ["0123456789abcdef0123456789abcdef"]})
    );
}

#[tokio::test]
async fn a_layer_response_short_circuits_even_when_it_is_2xx() {
    let early = middleware::from_fn(|_: Request, _: Next| async {
        (StatusCode::OK, [("x-cached", "yes")], "from the layer").into_response()
    });
    let router = callback(&verifier().await, ServiceBuilder::new().layer(early));
    let (_, decision) = decision(router, &metadata()).await;
    assert_eq!(decision["decision"], "respond");
    assert_eq!(decision["status"], 200);
    assert_eq!(decision["headers"]["x-cached"], json!(["yes"]));
    assert_eq!(decision["body"], "from the layer");
}

#[tokio::test]
async fn a_short_circuit_body_over_48_kib_is_cut_to_48_kib() {
    let early = middleware::from_fn(|_: Request, _: Next| async {
        let body = [vec![b'a'; 40 * 1024], vec![b'b'; 40 * 1024]].concat();
        (StatusCode::FORBIDDEN, body).into_response()
    });
    let router = callback(&verifier().await, ServiceBuilder::new().layer(early));
    let (_, decision) = decision(router, &metadata()).await;
    assert_eq!(decision["decision"], "respond");
    assert_eq!(decision["status"], 403);
    let body = decision["body"].as_str().unwrap();
    assert_eq!(body.len(), 48 * 1024);
    assert_eq!(body[..40 * 1024], "a".repeat(40 * 1024));
    assert_eq!(body[40 * 1024..], "b".repeat(8 * 1024));
}

#[tokio::test]
async fn a_rejecting_layer_responds_with_its_status() {
    let mut rejected = metadata();
    rejected["headers"]["authorization"] = json!(["Bearer bad"]);
    let router = callback(
        &verifier().await,
        ServiceBuilder::new().layer(middleware::from_fn(authorize)),
    );
    let (_, decision) = decision(router, &rejected).await;
    assert_eq!(decision["decision"], "respond");
    assert_eq!(decision["status"], 401);
}

/// A layer that counts how often it ran.
macro_rules! counting {
    ($ran:ident) => {{
        let counter = std::sync::Arc::clone(&$ran);
        middleware::from_fn(move |request: Request, next: Next| {
            let counter = std::sync::Arc::clone(&counter);
            async move {
                counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                next.run(request).await
            }
        })
    }};
}

#[tokio::test]
async fn callbacks_off_a_verified_connection_or_not_provided_answer_401_before_any_layer() {
    let ran = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let verifier = verifier().await;
    let router = callback(&verifier, ServiceBuilder::new().layer(counting!(ran)));
    // Served without `vanguard_sdk::serve`: no request carries a hello.
    let plain = tower::ServiceExt::oneshot(
        router.clone(),
        Request::post("/")
            .body(axum::body::Body::from(metadata().to_string()))
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(plain.status(), StatusCode::UNAUTHORIZED);
    // A connection Vanguard opened for `orders@1.8.0`, which provides no middleware.
    let addr = serving(router, verifier).await;
    let (status, _) = post_as(addr, "orders@1.8.0", "/", &metadata()).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    // A middleware `identity` does not provide.
    let mut billing = metadata();
    billing["middleware"] = json!("billing");
    let (status, _) = post_as(addr, "identity@1.0.0", "/", &billing).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(ran.load(std::sync::atomic::Ordering::SeqCst), 0);
    // A connection without a hello is closed before the request is read.
    let request = hyper::Request::post("/")
        .body(metadata().to_string())
        .unwrap();
    let stranger = TestSigner::generate(1);
    assert!(
        through_hello(addr, &stranger, "identity@1.0.0", "identity-1", request)
            .await
            .is_none()
    );
}

#[tokio::test]
async fn every_middleware_the_service_provides_is_served() {
    let ran = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let router = callback(
        &verifier().await,
        ServiceBuilder::new().layer(counting!(ran)),
    );
    let mut audit = metadata();
    audit["middleware"] = json!("audit");
    let (status, decision) = decision(router, &audit).await;
    assert_eq!(status, StatusCode::OK, "{decision}");
    assert_eq!(ran.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test]
async fn layers_read_the_connection_hello() {
    let inspect = middleware::from_fn(|request: Request, next: Next| async move {
        let hello = request
            .extensions()
            .get::<ConnectionHello>()
            .cloned()
            .expect("the connection hello");
        assert_eq!(hello.service(), "identity");
        assert_eq!(hello.version(), "1.0.0");
        assert_eq!(hello.replica_id(), "identity-1");
        assert_eq!(hello.key_generation(), 1);
        next.run(request).await
    });
    let router = callback(&verifier().await, ServiceBuilder::new().layer(inspect));
    let (status, decision) = decision(router, &metadata()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(decision["decision"], "approve");
}

#[tokio::test]
async fn a_layer_cannot_edit_vanguards_headers() {
    let forge = middleware::from_fn(|mut request: Request, next: Next| async move {
        request
            .headers_mut()
            .insert("vanguard-client-ip", HeaderValue::from_static("10.0.0.1"));
        let mut response = next.run(request).await;
        response
            .headers_mut()
            .insert("vanguard-route", HeaderValue::from_static("admin"));
        response
    });
    let router = callback(&verifier().await, ServiceBuilder::new().layer(forge));
    let (_, decision) = decision(router, &metadata()).await;
    assert_eq!(decision["decision"], "approve");
    assert_eq!(
        decision["request_headers"],
        json!({"set": {}, "remove": []})
    );
    assert_eq!(decision["response_headers"], json!({}));
}

/// `x-internal*` headers are gateway-to-app data: a layer may set and remove them, and
/// add them to its responses; Vanguard forwards the request ones and never hands a client
/// a response one.
#[tokio::test]
async fn layers_may_edit_internal_headers() {
    let mut forwarded = metadata();
    forwarded["headers"]["x-internal-trace"] = json!(["t-0"]);
    let internal = middleware::from_fn(|mut request: Request, next: Next| async move {
        let headers = request.headers_mut();
        headers.insert("x-internal-user", HeaderValue::from_static("42"));
        headers.remove("x-internal-trace");
        let mut response = next.run(request).await;
        response
            .headers_mut()
            .insert("x-internal-session", HeaderValue::from_static("s-1"));
        response
    });
    let router = callback(&verifier().await, ServiceBuilder::new().layer(internal));
    let (_, approval) = decision(router, &forwarded).await;
    assert_eq!(approval["decision"], "approve", "{approval}");
    assert_eq!(
        approval["request_headers"],
        json!({"set": {"x-internal-user": ["42"]}, "remove": ["x-internal-trace"]})
    );
    assert_eq!(
        approval["response_headers"],
        json!({"x-internal-session": ["s-1"]})
    );

    let early = middleware::from_fn(|_: Request, _: Next| async {
        (
            StatusCode::UNAUTHORIZED,
            [
                ("x-internal-reason", "expired"),
                ("www-authenticate", "Bearer"),
            ],
            "",
        )
            .into_response()
    });
    let router = callback(&verifier().await, ServiceBuilder::new().layer(early));
    let (_, answer) = decision(router, &metadata()).await;
    assert_eq!(answer["decision"], "respond");
    assert_eq!(answer["headers"]["x-internal-reason"], json!(["expired"]));
    assert_eq!(answer["headers"]["www-authenticate"], json!(["Bearer"]));
}
