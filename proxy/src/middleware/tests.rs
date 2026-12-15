//! The middleware callback through the pipeline, against a scripted callback server and a
//! test upstream.

use crate::{
    pipeline::log::take_records,
    upstream::{
        forward_tests::{Setup, base, get, send},
        testing::{Speaks, TestUpstream},
    },
};
use http_body_util::{BodyExt, Full};
use hyper::{Request, Response, StatusCode, body::Bytes, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::{cell::RefCell, convert::Infallible, net::SocketAddr, rc::Rc, time::Duration};
use tokio::{net::TcpListener, task::LocalSet};
use vanguard_postgres::models::middleware_bindings;

const SECRET: [u8; 32] = [7; 32];

/// What the callback received: its headers and JSON body.
struct Received {
    signature: Option<String>,
    body: Value,
    raw: Bytes,
}

/// A callback server that answers every call with `answer` after `delay`.
struct Callback {
    addr: SocketAddr,
    received: Rc<RefCell<Vec<Received>>>,
}

impl Callback {
    async fn start(status: StatusCode, answer: Value, delay: Duration) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let received = Rc::new(RefCell::new(Vec::new()));
        let log = Rc::clone(&received);
        tokio::task::spawn_local(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let log = Rc::clone(&log);
                let answer = answer.clone();
                tokio::task::spawn_local(async move {
                    let service = service_fn(move |request: Request<hyper::body::Incoming>| {
                        let log = Rc::clone(&log);
                        let answer = answer.clone();
                        async move {
                            let signature = request
                                .headers()
                                .get("vanguard-signature")
                                .map(|value| value.to_str().unwrap().to_owned());
                            let raw = request.into_body().collect().await.unwrap().to_bytes();
                            log.borrow_mut().push(Received {
                                signature,
                                body: serde_json::from_slice(&raw).unwrap_or(Value::Null),
                                raw,
                            });
                            tokio::time::sleep(delay).await;
                            let mut response =
                                Response::new(Full::new(Bytes::from(answer.to_string())));
                            *response.status_mut() = status;
                            Ok::<_, Infallible>(response)
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        Self { addr, received }
    }

    fn approving() -> impl Future<Output = Self> {
        Self::start(
            StatusCode::OK,
            json!({"decision": "approve"}),
            Duration::ZERO,
        )
    }

    fn calls(&self) -> usize {
        self.received.borrow().len()
    }
}

fn binding(callback: SocketAddr, secret: Option<&[u8]>) -> middleware_bindings::Model {
    middleware_bindings::Model {
        service_id: "service".into(),
        callback_url: format!("http://{callback}/vanguard/check"),
        signing_secret: secret.map(<[u8]>::to_vec),
        timeout_ms: 200,
        forward_headers: vec!["authorization".into()],
    }
}

fn bound(upstream: &TestUpstream, middleware: middleware_bindings::Model) -> Setup {
    Setup {
        middleware: Some(middleware),
        ..Setup::to(base(upstream, "http"))
    }
}

fn verify(received: &Received) {
    let signature = received.signature.as_deref().expect("signed");
    let (timestamp, mac) = signature
        .strip_prefix("t=")
        .and_then(|rest| rest.split_once(",v1="))
        .expect("t=<seconds>,v1=<hex>");
    let mut signed = format!("{timestamp}.").into_bytes();
    signed.extend_from_slice(&received.raw);
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, &SECRET);
    let expected = ring::hmac::sign(&key, &signed);
    let hex: String = expected
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    assert_eq!(mac, hex, "signature over the timestamp and body");
}

#[tokio::test]
async fn an_approved_request_reaches_the_upstream_once_after_a_signed_metadata_callback() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            let callback = Callback::approving().await;
            let gateway = bound(&upstream, binding(callback.addr, Some(&SECRET))).gateway();
            take_records();
            let request = Request::builder()
                .method("POST")
                .uri("/r/orders?id=7")
                .header("host", "orders.example")
                .header("authorization", "Bearer token")
                .header("x-not-forwarded", "1")
                .body(Bytes::from(vec![b'x'; 256 * 1024]))
                .unwrap();
            let reply = send(&gateway, request).await;
            assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
            assert_eq!(upstream.observed.requests.get(), 1);
            assert_eq!(
                reply.body["body_bytes"],
                256 * 1024,
                "the body streamed upstream"
            );

            let received = callback.received.borrow();
            assert_eq!(received.len(), 1);
            let call = &received[0];
            verify(call);
            assert_eq!(call.body["method"], "POST");
            assert_eq!(call.body["authority"], "orders.example");
            assert_eq!(call.body["path"], "/r/orders?id=7");
            assert_eq!(
                call.body["headers"],
                json!({"authorization": ["Bearer token"]})
            );
            assert_eq!(call.body["client_ip"], "192.0.2.10");
            assert_eq!(call.body["service"], "service");
            assert_eq!(call.body["route"], "route");
            assert!(call.body["request_id"].is_string());
            assert!(call.raw.len() < 1024, "metadata only, never the body");

            let record = take_records().pop().expect("a completion record");
            assert!(record.contains_key("middleware_us"), "{record:?}");
        })
        .await;
}

#[tokio::test]
async fn a_respond_decision_answers_without_contacting_the_upstream() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            let callback = Callback::start(
                StatusCode::OK,
                json!({
                    "decision": "respond",
                    "status": 401,
                    "headers": {"www-authenticate": "Bearer"},
                    "body": "{\"message\":\"unauthorized\"}",
                }),
                Duration::ZERO,
            )
            .await;
            let gateway = bound(&upstream, binding(callback.addr, Some(&SECRET))).gateway();
            let reply = send(&gateway, get("/r")).await;
            assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
            assert_eq!(reply.headers["www-authenticate"], "Bearer");
            assert_eq!(reply.body, json!({"message": "unauthorized"}));
            assert_eq!(upstream.observed.requests.get(), 0);
        })
        .await;
}

#[tokio::test]
async fn failures_fail_closed_and_never_reach_the_upstream() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            let closed = {
                let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
                listener.local_addr().unwrap()
            };
            let slow = Callback::start(
                StatusCode::OK,
                json!({"decision": "approve"}),
                Duration::from_millis(500),
            )
            .await;
            let failing = Callback::start(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"decision": "approve"}),
                Duration::ZERO,
            )
            .await;
            let garbled =
                Callback::start(StatusCode::OK, json!({"decision": "maybe"}), Duration::ZERO).await;
            let unsigned = Callback::approving().await;
            for (middleware, expected) in [
                (binding(closed, Some(&SECRET)), StatusCode::BAD_GATEWAY),
                (
                    binding(slow.addr, Some(&SECRET)),
                    StatusCode::GATEWAY_TIMEOUT,
                ),
                (
                    binding(failing.addr, Some(&SECRET)),
                    StatusCode::BAD_GATEWAY,
                ),
                (
                    binding(garbled.addr, Some(&SECRET)),
                    StatusCode::BAD_GATEWAY,
                ),
                (binding(unsigned.addr, None), StatusCode::BAD_GATEWAY),
            ] {
                let url = middleware.callback_url.clone();
                let gateway = bound(&upstream, middleware).gateway();
                let reply = send(&gateway, get("/r")).await;
                assert_eq!(reply.status, expected, "{url}");
            }
            assert_eq!(
                unsigned.calls(),
                0,
                "a binding without a secret is never called"
            );
            assert_eq!(upstream.observed.requests.get(), 0);
        })
        .await;
}

#[tokio::test]
async fn services_without_a_binding_forward_without_a_callback() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            let gateway = Setup::to(base(&upstream, "http")).gateway();
            take_records();
            assert_eq!(send(&gateway, get("/r")).await.status, StatusCode::OK);
            let record = take_records().pop().unwrap();
            assert!(!record.contains_key("middleware_us"));
        })
        .await;
}

#[tokio::test]
async fn an_approval_replaces_identity_headers_and_removes_consumed_credentials() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            let callback = Callback::start(
                StatusCode::OK,
                json!({
                    "decision": "approve",
                    "request_headers": {"set": {"x-user-id": "42"}, "remove": ["authorization"]},
                }),
                Duration::ZERO,
            )
            .await;
            let gateway = bound(&upstream, binding(callback.addr, Some(&SECRET))).gateway();
            let request = Request::builder()
                .uri("/r")
                .header("host", "orders.example")
                .header("authorization", "Bearer token")
                .header("x-user-id", "spoofed")
                .header("x-user-id", "also-spoofed")
                .body(Bytes::new())
                .unwrap();
            let reply = send(&gateway, request).await;
            assert_eq!(reply.status, StatusCode::OK);
            assert_eq!(upstream.observed.requests.get(), 1);
            let headers = &reply.body["headers"];
            assert_eq!(headers["x-user-id"], "42", "only the approved value");
            assert!(headers.get("authorization").is_none(), "{headers}");
            assert_eq!(headers["host"], format!("{}", upstream.addr));
        })
        .await;
}

#[tokio::test]
async fn approved_response_headers_reach_the_client() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            let callback = Callback::start(
                StatusCode::OK,
                json!({
                    "decision": "approve",
                    "response_headers": {"set-cookie": "session=renewed", "x-auth": "ok"},
                }),
                Duration::ZERO,
            )
            .await;
            let gateway = bound(&upstream, binding(callback.addr, Some(&SECRET))).gateway();
            let reply = send(&gateway, get("/r")).await;
            assert_eq!(reply.status, StatusCode::OK);
            assert_eq!(reply.headers["set-cookie"], "session=renewed");
            assert_eq!(reply.headers["x-auth"], "ok");
        })
        .await;
}

#[tokio::test]
async fn an_approval_that_edits_reserved_headers_fails_closed() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            for edits in [
                json!({"set": {"host": "elsewhere.example"}}),
                json!({"remove": ["content-length"]}),
                json!({"set": {"transfer-encoding": "chunked"}}),
            ] {
                let callback = Callback::start(
                    StatusCode::OK,
                    json!({"decision": "approve", "request_headers": edits}),
                    Duration::ZERO,
                )
                .await;
                let gateway = bound(&upstream, binding(callback.addr, Some(&SECRET))).gateway();
                assert_eq!(
                    send(&gateway, get("/r")).await.status,
                    StatusCode::BAD_GATEWAY,
                    "{edits}"
                );
            }
            assert_eq!(upstream.observed.requests.get(), 0);
        })
        .await;
}

#[tokio::test]
async fn header_values_may_repeat_as_arrays() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            let callback = Callback::start(
                StatusCode::OK,
                json!({
                    "decision": "approve",
                    "request_headers": {"set": {"x-role": ["reader", "writer"]}},
                    "response_headers": {"set-cookie": ["a=1", "b=2"], "vary": ["origin", "cookie"]},
                }),
                Duration::ZERO,
            )
            .await;
            let gateway = bound(&upstream, binding(callback.addr, Some(&SECRET))).gateway();
            let reply = send(&gateway, get("/r")).await;
            assert_eq!(reply.status, StatusCode::OK);
            assert_eq!(reply.body["headers"]["x-role"], "reader, writer");
            let cookies: Vec<_> = reply.headers.get_all("set-cookie").iter().collect();
            assert_eq!(cookies, ["a=1", "b=2"]);
            let vary: Vec<_> = reply.headers.get_all("vary").iter().collect();
            assert_eq!(vary, ["origin", "cookie"]);
        })
        .await;
}

#[tokio::test]
async fn a_streaming_grpc_call_is_approved_from_metadata_and_keeps_its_trailers() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::H2c, Duration::ZERO).await;
            let callback = Callback::approving().await;
            let gateway = Setup {
                middleware: Some(binding(callback.addr, Some(&SECRET))),
                ..Setup::to(format!("grpc://{}/", upstream.addr))
            }
            .gateway();
            // A 1 MiB client-streaming call; the callback sees only its metadata.
            let request = Request::builder()
                .version(hyper::Version::HTTP_2)
                .method("POST")
                .uri("http://client.example/r/orders.v1.Orders/Upload")
                .header("content-type", "application/grpc")
                .header("x-want-grpc-status", "0")
                .body(Bytes::from(vec![b'g'; 64 * 16 * 1024]))
                .unwrap();
            let response = gateway.handle(request, crate::fixtures::client()).await;
            assert_eq!(response.status(), StatusCode::OK);
            let collected = response.into_body().collect().await.unwrap();
            assert_eq!(collected.trailers().expect("trailers")["grpc-status"], "0");
            let echoed: Value = serde_json::from_slice(&collected.to_bytes()).unwrap();
            assert_eq!(echoed["body_bytes"], 64 * 16 * 1024);
            assert_eq!(upstream.observed.requests.get(), 1);
            let calls = callback.received.borrow();
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].body["path"], "/r/orders.v1.Orders/Upload");
            assert!(calls[0].raw.len() < 1024, "metadata only");
        })
        .await;
}

#[tokio::test]
async fn a_missing_callback_endpoint_fails_closed() {
    LocalSet::new()
        .run_until(async {
            let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
            let missing = Callback::start(
                StatusCode::NOT_FOUND,
                json!({"message": "no route"}),
                Duration::ZERO,
            )
            .await;
            let gateway = bound(&upstream, binding(missing.addr, Some(&SECRET))).gateway();
            assert_eq!(
                send(&gateway, get("/r")).await.status,
                StatusCode::BAD_GATEWAY
            );
            assert_eq!(upstream.observed.requests.get(), 0);
        })
        .await;
}
