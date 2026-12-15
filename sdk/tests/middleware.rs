//! The middleware callback route, driven with signed callbacks as Vanguard sends them.

use axum::{
    Extension, Router,
    body::{Body, to_bytes},
    extract::Request,
    http::{HeaderValue, StatusCode, header::SET_COOKIE},
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};
use tower::{ServiceBuilder, ServiceExt};
use vanguard_sdk::{
    SigningSecret,
    middleware::{GatewayContext, callback},
};

fn secret() -> SigningSecret {
    SigningSecret::from_hex("5a".repeat(32))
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
    })
}

/// A callback signed the way Vanguard signs it, `age` seconds ago.
fn signed(body: &Value, key: &[u8], age: u64) -> Request {
    let body = body.to_string();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        - age;
    let mut signed = format!("{now}.").into_bytes();
    signed.extend_from_slice(body.as_bytes());
    let tag = ring::hmac::sign(&ring::hmac::Key::new(ring::hmac::HMAC_SHA256, key), &signed);
    let hex: String = tag
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    Request::builder()
        .method("POST")
        .uri("/")
        .header("vanguard-signature", format!("t={now},v1={hex}"))
        .header("content-type", "application/json")
        .body(Body::from(body))
        .unwrap()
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
        &secret(),
        ServiceBuilder::new().layer(middleware::from_fn(pass)),
    )
    .unwrap();
    let (status, decision) = decision(router, signed(&metadata(), &[0x5a; 32], 0)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(decision["decision"], "approve");
    assert_eq!(
        decision["request_headers"],
        json!({"set": {}, "remove": []})
    );
}

#[tokio::test]
async fn unsigned_forged_or_stale_callbacks_never_run_the_chain() {
    let ran = Arc::new(Mutex::new(0));
    let counter = Arc::clone(&ran);
    let counting = middleware::from_fn(move |request: Request, next: Next| {
        let counter = Arc::clone(&counter);
        async move {
            *counter.lock().unwrap() += 1;
            next.run(request).await
        }
    });
    let router = callback(&secret(), ServiceBuilder::new().layer(counting)).unwrap();
    let mut unsigned = signed(&metadata(), &[0x5a; 32], 0);
    unsigned.headers_mut().remove("vanguard-signature");
    for request in [
        unsigned,
        signed(&metadata(), &[0x11; 32], 0),
        signed(&metadata(), &[0x5a; 32], 3_600),
    ] {
        let (status, _) = decision(router.clone(), request).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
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
    let router = callback(&secret(), layers).unwrap();
    let (status, decision) = decision(router, signed(&metadata(), &[0x5a; 32], 0)).await;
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
    let router = callback(&secret(), ServiceBuilder::new().layer(early)).unwrap();
    let (_, decision) = decision(router, signed(&metadata(), &[0x5a; 32], 0)).await;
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
        &secret(),
        ServiceBuilder::new().layer(middleware::from_fn(authorize)),
    )
    .unwrap();
    let (_, decision) = decision(router, signed(&rejected, &[0x5a; 32], 0)).await;
    assert_eq!(decision["decision"], "respond");
    assert_eq!(decision["status"], 401);
}

#[test]
fn a_short_secret_is_refused() {
    let layers = ServiceBuilder::new().layer(middleware::from_fn(pass));
    assert!(callback(&SigningSecret::from_hex("ab".repeat(8)), layers).is_err());
}
