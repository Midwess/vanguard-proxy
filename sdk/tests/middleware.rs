//! The named middleware callback route, driven with signed callbacks as Vanguard sends
//! them.

mod support;

use axum::{
    Extension, Router,
    body::{Body, to_bytes},
    extract::Request,
    http::{HeaderValue, StatusCode, header::SET_COOKIE},
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};
use support::{Hop, SigningAdmin, TestSigner, unix_now};
use tower::{ServiceBuilder, ServiceExt};
use vanguard_sdk::{
    GatewayVerifier, HopTarget, NamedMiddleware, ReplicaGroupDefinition, VerifiedGatewayRequest,
    middleware::{GatewayContext, callback},
};

/// A verifier for replica `identity-1` of `identity@1.0.0`, which provides `auth` and
/// `audit`, built from a registration with the RFC 8032 key.
async fn verifier() -> GatewayVerifier {
    let admin = SigningAdmin::start(vec![TestSigner::rfc8032().published()]).await;
    admin
        .verifier("identity", "1.0.0", "identity-1", &["auth", "audit"])
        .await
}

/// `identity-1`'s callback hop for `target` (`m=<name>` or `rt=<route>`).
fn hop(target: &str) -> Hop<'_> {
    Hop {
        request_id: "0123456789abcdef0123456789abcdef",
        hop: 0,
        service: "identity@1.0.0",
        replica: "identity-1",
        target,
        listener: "proxy",
        client_ip: "192.0.2.10",
        signed_headers: &[],
    }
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

/// A callback as Vanguard posts it to `path`, signed for `m=auth`.
fn posted(path: &str, body: &Value) -> Request {
    signed(path, body, "m=auth")
}

/// A callback to `path` signed for `target`, over its body.
fn signed(path: &str, body: &Value, target: &str) -> Request {
    let body = body.to_string();
    let mut request = Request::builder()
        .method("POST")
        .uri(path)
        .header("host", "10.0.5.3:8080")
        .header("content-type", "application/json")
        .body(())
        .unwrap();
    TestSigner::rfc8032().sign(
        &mut request,
        &hop(target),
        unix_now(),
        Some(body.as_bytes()),
    );
    request.map(|()| Body::from(body))
}

async fn decision(router: Router, request: Request) -> (StatusCode, Value) {
    let response = router.oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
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
    let (status, decision) = decision(router, posted("/", &metadata())).await;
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
    let api = Router::new().route("/orders", axum::routing::get(|| async { "orders" }));
    let app = api.nest(
        &auth.path,
        callback(
            &verifier().await,
            ServiceBuilder::new().layer(middleware::from_fn(pass)),
        ),
    );
    let (status, decision) = decision(
        app.clone(),
        posted("/_vanguard/middleware/auth", &metadata()),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(decision["decision"], "approve");
    let other = app
        .oneshot(posted("/_vanguard/middleware/audit", &metadata()))
        .await
        .unwrap();
    assert_eq!(other.status(), StatusCode::NOT_FOUND);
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
        let (status, _) = decision(router.clone(), posted("/", &body)).await;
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
    let (status, decision) = decision(router, posted("/", &metadata())).await;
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
    let (_, decision) = decision(router, posted("/", &metadata())).await;
    assert_eq!(decision["decision"], "respond");
    assert_eq!(decision["status"], 200);
    assert_eq!(decision["headers"]["x-cached"], json!(["yes"]));
    assert_eq!(decision["body"], "from the layer");
}

#[tokio::test]
async fn a_rejecting_layer_responds_with_its_status() {
    let mut rejected = metadata();
    rejected["headers"]["authorization"] = json!(["Bearer bad"]);
    let router = callback(
        &verifier().await,
        ServiceBuilder::new().layer(middleware::from_fn(authorize)),
    );
    let (_, decision) = decision(router, posted("/", &rejected)).await;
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
async fn callbacks_without_a_valid_signature_answer_401_before_any_layer() {
    let ran = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let router = callback(
        &verifier().await,
        ServiceBuilder::new().layer(counting!(ran)),
    );
    let unsigned = Request::builder()
        .method("POST")
        .uri("/")
        .body(Body::from(metadata().to_string()))
        .unwrap();
    // A forward's signature, a middleware this service does not provide, and a body
    // changed after signing.
    let forward = signed("/", &metadata(), "rt=orders-read");
    let unknown = signed("/", &metadata(), "m=billing");
    let mut tampered = posted("/", &metadata());
    *tampered.body_mut() = Body::from(metadata().to_string().replace("orders", "ordors"));
    for request in [unsigned, forward, unknown, tampered] {
        let response = router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }
    assert_eq!(ran.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[tokio::test]
async fn the_signed_middleware_must_be_the_one_the_body_names() {
    let ran = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let router = callback(
        &verifier().await,
        ServiceBuilder::new().layer(counting!(ran)),
    );
    let mut audit = metadata();
    audit["middleware"] = json!("audit");
    let (status, _) = decision(router.clone(), signed("/", &audit, "m=auth")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, decision) = decision(router, signed("/", &audit, "m=audit")).await;
    assert_eq!(status, StatusCode::OK, "{decision}");
    assert_eq!(ran.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test]
async fn layers_read_the_verified_signature() {
    let inspect = middleware::from_fn(|request: Request, next: Next| async move {
        let verified = request
            .extensions()
            .get::<VerifiedGatewayRequest>()
            .cloned()
            .expect("the verified signature");
        assert_eq!(verified.target, HopTarget::Middleware("auth".into()));
        assert_eq!(verified.service, "identity");
        assert_eq!(verified.version, "1.0.0");
        assert_eq!(verified.request_id, "0123456789abcdef0123456789abcdef");
        assert_eq!(verified.hop, 0);
        next.run(request).await
    });
    let router = callback(&verifier().await, ServiceBuilder::new().layer(inspect));
    let (status, decision) = decision(router, posted("/", &metadata())).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(decision["decision"], "approve");
}

#[tokio::test]
async fn a_layer_cannot_edit_the_gateway_signature() {
    let forge = middleware::from_fn(|mut request: Request, next: Next| async move {
        request
            .headers_mut()
            .insert("vanguard-signature", HeaderValue::from_static("v2;forged"));
        next.run(request).await
    });
    let router = callback(&verifier().await, ServiceBuilder::new().layer(forge));
    let (_, decision) = decision(router, posted("/", &metadata())).await;
    assert_eq!(decision["decision"], "approve");
    assert_eq!(
        decision["request_headers"],
        json!({"set": {}, "remove": []})
    );
}
