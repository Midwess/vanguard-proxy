//! Middleware chains through the pipeline, against scripted provider replicas and a test
//! upstream.

use super::testing::{Provider, declaration};
use crate::{
    pipeline::log::take_records,
    upstream::{
        forward_tests::{Setup, base, get, send, send_from},
        testing::{Speaks, TestUpstream},
    },
};
use http_body_util::{BodyExt, Full};
use hyper::{
    Request, Response, StatusCode, body::Bytes, header::HeaderValue, server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::{
    cell::{Cell, RefCell},
    convert::Infallible,
    net::SocketAddr,
    rc::Rc,
    time::Duration,
};
use tokio::{net::TcpListener, task::LocalSet};

/// What a provider replica received: the path it was called at, the JSON body, and its
/// request line and headers.
struct Received {
    path: String,
    body: Value,
    raw: Bytes,
    method: String,
    /// `Host`, as an HTTP/1.1 replica receives the authority.
    authority: String,
    path_and_query: String,
    /// The names of the `vanguard-*` headers the callback carried.
    gateway_headers: Vec<String>,
}

/// A scripted provider replica that answers every callback with `answer` after `delay`,
/// and appends `label` to a shared call log.
struct Callback {
    addr: SocketAddr,
    received: Rc<RefCell<Vec<Received>>>,
    /// Each connection's verified hello, in accept order.
    hellos: Rc<RefCell<Vec<crate::hello::testing::ReceivedHello>>>,
}

impl Callback {
    async fn start(status: StatusCode, answer: Value, delay: Duration) -> Self {
        Self::logged(status, answer, delay, "", &Rc::default()).await
    }

    async fn logged(
        status: StatusCode,
        answer: Value,
        delay: Duration,
        label: &'static str,
        calls: &Rc<RefCell<Vec<&'static str>>>,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let received = Rc::new(RefCell::new(Vec::new()));
        let log = Rc::clone(&received);
        let hellos = Rc::new(RefCell::new(Vec::new()));
        let hello_log = Rc::clone(&hellos);
        let calls = Rc::clone(calls);
        tokio::task::spawn_local(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                let log = Rc::clone(&log);
                let hello_log = Rc::clone(&hello_log);
                let calls = Rc::clone(&calls);
                let answer = answer.clone();
                tokio::task::spawn_local(async move {
                    let hello = crate::hello::testing::read_hello(&mut stream).await;
                    hello_log.borrow_mut().push(hello);
                    let service = service_fn(move |request: Request<hyper::body::Incoming>| {
                        let log = Rc::clone(&log);
                        let calls = Rc::clone(&calls);
                        let answer = answer.clone();
                        async move {
                            calls.borrow_mut().push(label);
                            let path = request.uri().path().to_owned();
                            let method = request.method().as_str().to_owned();
                            let path_and_query = request.uri().to_string();
                            let headers = request.headers();
                            let authority = headers
                                .get("host")
                                .map(|host| host.to_str().unwrap().to_owned())
                                .unwrap_or_default();
                            let gateway_headers = headers
                                .keys()
                                .map(|name| name.as_str())
                                .filter(|name| name.starts_with("vanguard-"))
                                .map(str::to_owned)
                                .collect();
                            let raw = request.into_body().collect().await.unwrap().to_bytes();
                            log.borrow_mut().push(Received {
                                path,
                                body: serde_json::from_slice(&raw).unwrap_or(Value::Null),
                                raw,
                                method,
                                authority,
                                path_and_query,
                                gateway_headers,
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
        Self {
            addr,
            received,
            hellos,
        }
    }

    async fn answering(answer: Value) -> Self {
        Self::start(StatusCode::OK, answer, Duration::ZERO).await
    }

    fn approving() -> impl Future<Output = Self> {
        Self::answering(json!({"decision": "approve"}))
    }

    fn url(&self) -> String {
        format!("http://{}/", self.addr)
    }

    fn calls(&self) -> usize {
        self.received.borrow().len()
    }
}

/// A port nothing listens on: connecting is refused.
fn closed_port() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

/// The service's chain is `auth`, provided by one replica at `callback`.
fn guarded(upstream: &TestUpstream, callback: &Callback) -> Setup {
    Setup::to(base(upstream, "http")).with_chain(
        &["auth"],
        vec![Provider::new("identity", "auth", [callback.url()])],
    )
}

mod chain {
    use super::*;

    #[tokio::test]
    async fn an_approved_request_reaches_the_upstream_once_after_a_metadata_callback() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let callback = Callback::approving().await;
                let mut identity = Provider::new("identity", "auth", []);
                identity.replicas = vec![(
                    "r0".into(),
                    format!("http://{}/app", callback.addr),
                    1,
                    "current",
                )];
                let gateway = Setup::to(base(&upstream, "http"))
                    .with_chain(&["auth"], vec![identity])
                    .gateway();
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
                // The replica's base path followed by the middleware's path.
                assert_eq!(call.path, "/app/_vanguard/middleware/auth");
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
                assert_eq!(call.body["middleware"], "auth");
                assert!(call.body["request_id"].is_string());
                assert!(call.raw.len() < 1024, "metadata only, never the body");

                let record = take_records().pop().expect("a completion record");
                assert!(record.contains_key("middleware_us"), "{record:?}");
            })
            .await;
    }

    #[tokio::test]
    async fn every_callback_carries_the_resolved_client_ip() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let audit = Callback::approving().await;
                let auth = Callback::approving().await;
                let gateway = Setup {
                    trusted_proxies: vanguard_config::TrustedProxies::parse("10.0.0.0/8").unwrap(),
                    ..Setup::to(base(&upstream, "http")).with_chain(
                        &["auth", "audit"],
                        vec![
                            Provider::new("audit-svc", "audit", [audit.url()]),
                            Provider::new("identity", "auth", [auth.url()]),
                        ],
                    )
                }
                .gateway();
                // A dual-stack listener reports the IPv4 balancer as a mapped address.
                let balancer = crate::pipeline::exchange::Client::from(
                    "::ffff:10.0.0.5".parse::<std::net::IpAddr>().unwrap(),
                );
                let request = Request::builder()
                    .uri("/r")
                    .header("host", "client.example")
                    .header("x-forwarded-for", "198.51.100.9, ::ffff:203.0.113.7")
                    .body(Bytes::new())
                    .unwrap();
                let reply = send_from(&gateway, request, balancer).await;
                assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
                for callback in [&auth, &audit] {
                    let received = callback.received.borrow();
                    assert_eq!(received.len(), 1);
                    assert_eq!(received[0].body["client_ip"], "203.0.113.7");
                }
            })
            .await;
    }

    #[tokio::test]
    async fn callbacks_run_in_chain_order_before_the_upstream() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let calls = Rc::default();
                let approve = || json!({"decision": "approve"});
                let audit =
                    Callback::logged(StatusCode::OK, approve(), Duration::ZERO, "audit", &calls)
                        .await;
                let auth =
                    Callback::logged(StatusCode::OK, approve(), Duration::ZERO, "auth", &calls)
                        .await;
                let gateway = Setup::to(base(&upstream, "http"))
                    .with_chain(
                        &["auth", "audit"],
                        vec![
                            Provider::new("audit-svc", "audit", [audit.url()]),
                            Provider::new("identity", "auth", [auth.url()]),
                        ],
                    )
                    .gateway();
                for _ in 0..2 {
                    assert_eq!(send(&gateway, get("/r")).await.status, StatusCode::OK);
                }
                assert_eq!(*calls.borrow(), ["auth", "audit", "auth", "audit"]);
                assert_eq!(upstream.observed.requests.get(), 2);
            })
            .await;
    }

    #[tokio::test]
    async fn a_route_chain_replaces_or_turns_off_the_service_chain() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let auth = Callback::approving().await;
                let admin = Callback::approving().await;
                let providers = || {
                    vec![
                        Provider::new("identity", "auth", [auth.url()]),
                        Provider::new("admin-svc", "admin-only", [admin.url()]),
                    ]
                };
                let off = Setup {
                    route_chain: Some(Vec::new()),
                    ..Setup::to(base(&upstream, "http")).with_chain(&["auth"], providers())
                }
                .gateway();
                take_records();
                assert_eq!(send(&off, get("/r")).await.status, StatusCode::OK);
                assert_eq!(auth.calls(), 0);
                let record = take_records().pop().unwrap();
                assert!(!record.contains_key("middleware_us"), "{record:?}");

                let replaced = Setup {
                    route_chain: Some(vec!["admin-only".into()]),
                    ..Setup::to(base(&upstream, "http")).with_chain(&["auth"], providers())
                }
                .gateway();
                assert_eq!(send(&replaced, get("/r")).await.status, StatusCode::OK);
                assert_eq!((auth.calls(), admin.calls()), (0, 1));
                assert_eq!(upstream.observed.requests.get(), 2);
            })
            .await;
    }

    #[tokio::test]
    async fn routes_without_a_chain_forward_without_a_callback() {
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
    async fn a_respond_stops_later_callbacks_and_the_upstream() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let auth = Callback::answering(json!({
                    "decision": "respond",
                    "status": 401,
                    "headers": {"www-authenticate": "Bearer"},
                    "body": "{\"message\":\"unauthorized\"}",
                }))
                .await;
                let audit = Callback::approving().await;
                let gateway = Setup::to(base(&upstream, "http"))
                    .with_chain(
                        &["auth", "audit"],
                        vec![
                            Provider::new("identity", "auth", [auth.url()]),
                            Provider::new("audit-svc", "audit", [audit.url()]),
                        ],
                    )
                    .gateway();
                let reply = send(&gateway, get("/r")).await;
                assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
                assert_eq!(reply.headers["www-authenticate"], "Bearer");
                assert_eq!(reply.body, json!({"message": "unauthorized"}));
                assert_eq!(audit.calls(), 0);
                assert_eq!(upstream.observed.requests.get(), 0);
            })
            .await;
    }

    #[tokio::test]
    async fn header_edits_are_visible_to_the_next_callback_and_the_upstream() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let auth = Callback::answering(json!({
                    "decision": "approve",
                    "request_headers": {
                        "set": {"x-user-id": "u-42", "x-tier": "basic"},
                        "remove": ["authorization"],
                    },
                }))
                .await;
                let audit = Callback::answering(json!({
                    "decision": "approve",
                    "request_headers": {"set": {"x-tier": "gold"}},
                }))
                .await;
                let mut audit_provider = Provider::new("audit-svc", "audit", [audit.url()]);
                audit_provider.provides = vec![declaration(
                    "audit",
                    200,
                    &["x-user-id", "authorization", "x-tier"],
                )];
                let gateway = Setup::to(base(&upstream, "http"))
                    .with_chain(
                        &["auth", "audit"],
                        vec![
                            Provider::new("identity", "auth", [auth.url()]),
                            audit_provider,
                        ],
                    )
                    .gateway();
                let request = Request::builder()
                    .uri("/r")
                    .header("host", "orders.example")
                    .header("authorization", "Bearer token")
                    .header("x-user-id", "spoofed")
                    .header("x-tier", "platinum")
                    .body(Bytes::new())
                    .unwrap();
                let reply = send(&gateway, request).await;
                assert_eq!(reply.status, StatusCode::OK);
                let seen_by_audit = &audit.received.borrow()[0].body["headers"];
                assert_eq!(
                    *seen_by_audit,
                    json!({"x-user-id": ["u-42"], "x-tier": ["basic"]}),
                    "never the client's values or the removed credential"
                );
                let headers = &reply.body["headers"];
                assert_eq!(headers["x-user-id"], "u-42");
                assert_eq!(
                    headers["x-tier"], "gold",
                    "a later set replaces an earlier one"
                );
                assert!(headers.get("authorization").is_none(), "{headers}");
            })
            .await;
    }

    #[tokio::test]
    async fn set_cookie_from_every_approval_and_the_upstream_reaches_the_client() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let auth = Callback::answering(json!({
                    "decision": "approve",
                    "response_headers": {"set-cookie": "a=1", "x-trace": "1"},
                }))
                .await;
                let audit = Callback::answering(json!({
                    "decision": "approve",
                    "response_headers": {"set-cookie": "b=2", "x-trace": "2"},
                }))
                .await;
                let gateway = Setup::to(base(&upstream, "http"))
                    .with_chain(
                        &["auth", "audit"],
                        vec![
                            Provider::new("identity", "auth", [auth.url()]),
                            Provider::new("audit-svc", "audit", [audit.url()]),
                        ],
                    )
                    .gateway();
                let request = Request::builder()
                    .uri("/r")
                    .header("x-want-set-cookie", "c=3")
                    .body(Bytes::new())
                    .unwrap();
                let reply = send(&gateway, request).await;
                assert_eq!(reply.status, StatusCode::OK);
                let cookies: Vec<_> = reply.headers.get_all("set-cookie").iter().collect();
                assert_eq!(cookies, ["c=3", "a=1", "b=2"]);
                let traces: Vec<_> = reply.headers.get_all("x-trace").iter().collect();
                assert_eq!(traces, ["2"]);
            })
            .await;
    }

    #[tokio::test]
    async fn a_respond_after_an_approval_keeps_its_cookies_and_its_own_headers_win() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let auth = Callback::answering(json!({
                    "decision": "approve",
                    "response_headers": {"set-cookie": "s=renewed", "x-trace": "auth"},
                }))
                .await;
                let limiter = Callback::answering(json!({
                    "decision": "respond",
                    "status": 429,
                    "headers": {"retry-after": "1", "set-cookie": "rl=1", "x-trace": "limiter"},
                    "body": "",
                }))
                .await;
                let gateway = Setup::to(base(&upstream, "http"))
                    .with_chain(
                        &["auth", "limit"],
                        vec![
                            Provider::new("identity", "auth", [auth.url()]),
                            Provider::new("limiter", "limit", [limiter.url()]),
                        ],
                    )
                    .gateway();
                let reply = send(&gateway, get("/r")).await;
                assert_eq!(reply.status, StatusCode::TOO_MANY_REQUESTS);
                assert_eq!(reply.headers["retry-after"], "1");
                let cookies: Vec<_> = reply.headers.get_all("set-cookie").iter().collect();
                assert_eq!(cookies, ["s=renewed", "rl=1"]);
                let traces: Vec<_> = reply.headers.get_all("x-trace").iter().collect();
                assert_eq!(traces, ["limiter"]);
                assert_eq!(upstream.observed.requests.get(), 0);
            })
            .await;
    }

    #[tokio::test]
    async fn an_unregistered_name_answers_503_before_any_callback() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let auth = Callback::approving().await;
                let gateway = Setup::to(base(&upstream, "http"))
                    .with_chain(
                        &["auth", "audit"],
                        vec![Provider::new("identity", "auth", [auth.url()])],
                    )
                    .gateway();
                let reply = send(&gateway, get("/r")).await;
                assert_eq!(reply.status, StatusCode::SERVICE_UNAVAILABLE);
                assert_eq!(
                    reply.body,
                    json!({"message": "The middleware audit is not registered"})
                );
                assert_eq!(auth.calls(), 0, "no callback runs");
                assert_eq!(upstream.observed.requests.get(), 0);
            })
            .await;
    }
}

mod failures {
    use super::*;

    #[tokio::test]
    async fn a_refusing_replica_fails_over_to_another_replica() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let callback = Callback::approving().await;
                // `r0` refuses and sorts first, so the first pick dials it.
                let identity = Provider::new(
                    "identity",
                    "auth",
                    [format!("http://{}/", closed_port()), callback.url()],
                );
                let gateway = Setup::to(base(&upstream, "http"))
                    .with_chain(&["auth"], vec![identity])
                    .gateway();
                for _ in 0..4 {
                    assert_eq!(send(&gateway, get("/r")).await.status, StatusCode::OK);
                }
                assert_eq!(callback.calls(), 4);
                assert_eq!(
                    upstream.observed.requests.get(),
                    4,
                    "each request reached it once"
                );
            })
            .await;
    }

    /// Accepts connections and closes them at once, so a TLS handshake fails: a connect
    /// failure that the test can count.
    async fn failing_handshakes() -> (SocketAddr, Rc<Cell<usize>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepted = Rc::new(Cell::new(0));
        let counted = Rc::clone(&accepted);
        tokio::task::spawn_local(async move {
            while let Ok((stream, _)) = listener.accept().await {
                counted.set(counted.get() + 1);
                drop(stream);
            }
        });
        (addr, accepted)
    }

    #[tokio::test]
    async fn a_connect_failure_is_retried_once() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let mut attempts = Vec::new();
                let mut urls = Vec::new();
                for _ in 0..3 {
                    let (addr, accepted) = failing_handshakes().await;
                    urls.push(format!("https://{addr}/"));
                    attempts.push(accepted);
                }
                let gateway = Setup::to(base(&upstream, "http"))
                    .with_chain(&["auth"], vec![Provider::new("identity", "auth", urls)])
                    .gateway();
                let reply = send(&gateway, get("/r")).await;
                assert_eq!(reply.status, StatusCode::BAD_GATEWAY);
                assert_eq!(
                    reply.body,
                    json!({"message": "The middleware callback did not approve the request"})
                );
                let total: usize = attempts.iter().map(|count| count.get()).sum();
                assert_eq!(total, 2, "two connection attempts");
                assert_eq!(upstream.observed.requests.get(), 0);
            })
            .await;
    }

    #[tokio::test]
    async fn a_callback_that_reached_the_provider_is_never_resent() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                // Approves the first callback on a connection, then reads the second and
                // closes without answering it.
                let (addr, callbacks) = crate::upstream::testing::closing_after_first_answer(
                    r#"{"decision":"approve"}"#,
                )
                .await;
                let other = Callback::approving().await;
                let identity =
                    Provider::new("identity", "auth", [format!("http://{addr}/"), other.url()]);
                let gateway = Setup::to(base(&upstream, "http"))
                    .with_chain(&["auth"], vec![identity])
                    .gateway();
                // The first pick dials `addr`; the second pick goes to `other`, the third
                // back to `addr` on its pooled connection.
                for _ in 0..2 {
                    assert_eq!(send(&gateway, get("/r")).await.status, StatusCode::OK);
                }
                assert_eq!(
                    send(&gateway, get("/r")).await.status,
                    StatusCode::BAD_GATEWAY
                );
                assert_eq!(callbacks.get(), 2);
                assert_eq!(other.calls(), 1, "the callback was resent");
                assert_eq!(upstream.observed.requests.get(), 2);
            })
            .await;
    }

    #[tokio::test]
    async fn a_refused_hello_is_retried_on_another_provider_replica() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let (refusing, accepted) = crate::upstream::testing::refusing_hellos().await;
                let callback = Callback::approving().await;
                // `r0` refuses hellos and sorts first, so the first pick dials it.
                let identity = Provider::new(
                    "identity",
                    "auth",
                    [format!("http://{refusing}/"), callback.url()],
                );
                let gateway = Setup::to(base(&upstream, "http"))
                    .with_chain(&["auth"], vec![identity])
                    .gateway();
                for _ in 0..10 {
                    assert_eq!(send(&gateway, get("/r")).await.status, StatusCode::OK);
                }
                // Three refusals in a row take the replica out, like connect failures.
                assert_eq!(accepted.get(), 3);
                assert_eq!(callback.calls(), 10);
                let hellos = callback.hellos.borrow();
                assert_eq!(
                    hellos[0].replica, "r1",
                    "a hello for the replica that served"
                );
                assert_eq!(upstream.observed.requests.get(), 10);
            })
            .await;
    }

    #[tokio::test]
    async fn a_callback_read_on_a_new_connection_and_left_unanswered_is_not_resent() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                // Reads the callback whole, then closes without answering.
                let (failing, callbacks) =
                    crate::upstream::testing::failing_after_reading(Speaks::Http1).await;
                let other = Callback::approving().await;
                // `r0` sorts first, so the first pick dials it.
                let identity = Provider::new(
                    "identity",
                    "auth",
                    [format!("http://{failing}/"), other.url()],
                );
                let gateway = Setup::to(base(&upstream, "http"))
                    .with_chain(&["auth"], vec![identity])
                    .gateway();
                assert_eq!(
                    send(&gateway, get("/r")).await.status,
                    StatusCode::BAD_GATEWAY
                );
                assert_eq!(callbacks.get(), 1);
                assert_eq!(other.calls(), 0, "the callback was resent");
                assert_eq!(upstream.observed.requests.get(), 0);
                assert_eq!(
                    crate::upstream::forward_tests::failures(&gateway, failing),
                    0,
                    "a provider that read the callback was charged"
                );
            })
            .await;
    }

    /// Accepts connections and holds them open without sending a byte, so a TLS handshake
    /// with it waits until the connect timeout.
    async fn silent() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::task::spawn_local(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                held.push(stream);
            }
        });
        addr
    }

    #[tokio::test]
    async fn a_retry_left_without_a_connect_budget_does_not_count_against_its_replica() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let (first, second) = (silent().await, silent().await);
                // `r0` sorts first. Its connect times out after 900 ms of the callback's
                // 1,000, so the retry on `r1` has 100 ms.
                let mut identity = Provider::new(
                    "identity",
                    "auth",
                    [format!("https://{first}/"), format!("https://{second}/")],
                );
                identity.connect_timeout_ms = 900;
                identity.provides = vec![declaration("auth", 1_000, &["authorization"])];
                let gateway = Setup::to(base(&upstream, "http"))
                    .with_chain(&["auth"], vec![identity])
                    .gateway();
                assert_eq!(
                    send(&gateway, get("/r")).await.status,
                    StatusCode::GATEWAY_TIMEOUT
                );
                let failures =
                    |address| crate::upstream::forward_tests::failures(&gateway, address);
                assert_eq!(failures(first), 1, "a full connect timeout counts");
                assert_eq!(failures(second), 0, "the retry had only what was left");
                assert_eq!(upstream.observed.requests.get(), 0);
            })
            .await;
    }

    #[tokio::test]
    async fn a_slow_callback_answers_504() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let slow = Callback::start(
                    StatusCode::OK,
                    json!({"decision": "approve"}),
                    Duration::from_millis(500),
                )
                .await;
                let gateway = guarded(&upstream, &slow).gateway();
                let reply = send(&gateway, get("/r")).await;
                assert_eq!(reply.status, StatusCode::GATEWAY_TIMEOUT);
                assert_eq!(
                    reply.body,
                    json!({"message": "The middleware callback is timing out"})
                );
                assert_eq!(upstream.observed.requests.get(), 0);
            })
            .await;
    }

    #[tokio::test]
    async fn a_provider_without_an_eligible_replica_answers_502() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let outdated = Callback::approving().await;
                let mut identity = Provider::new("identity", "auth", []);
                identity
                    .replicas
                    .push(("old".into(), outdated.url(), 1, "outdated"));
                let gateway = Setup::to(base(&upstream, "http"))
                    .with_chain(&["auth"], vec![identity])
                    .gateway();
                assert_eq!(
                    send(&gateway, get("/r")).await.status,
                    StatusCode::BAD_GATEWAY
                );
                assert_eq!(outdated.calls(), 0, "outdated replicas are never called");
                assert_eq!(upstream.observed.requests.get(), 0);
            })
            .await;
    }

    #[tokio::test]
    async fn a_rejected_callback_stops_the_chain_with_502() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                // As the SDK answers a callback for a middleware its service does not provide.
                let rejecting =
                    Callback::start(StatusCode::UNAUTHORIZED, json!({}), Duration::ZERO).await;
                let audit = Callback::approving().await;
                let gateway = Setup::to(base(&upstream, "http"))
                    .with_chain(
                        &["auth", "audit"],
                        vec![
                            Provider::new("identity", "auth", [rejecting.url()]),
                            Provider::new("audit-svc", "audit", [audit.url()]),
                        ],
                    )
                    .gateway();
                assert_eq!(
                    send(&gateway, get("/r")).await.status,
                    StatusCode::BAD_GATEWAY
                );
                assert_eq!(rejecting.calls(), 1);
                assert_eq!(audit.calls(), 0);
                assert_eq!(upstream.observed.requests.get(), 0);
            })
            .await;
    }

    #[tokio::test]
    async fn other_failures_fail_closed_and_never_reach_the_upstream() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let failing = Callback::start(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({"decision": "approve"}),
                    Duration::ZERO,
                )
                .await;
                let garbled = Callback::answering(json!({"decision": "maybe"})).await;
                let missing = Callback::start(
                    StatusCode::NOT_FOUND,
                    json!({"message": "no route"}),
                    Duration::ZERO,
                )
                .await;
                for callback in [&failing, &garbled, &missing] {
                    let gateway = guarded(&upstream, callback).gateway();
                    assert_eq!(
                        send(&gateway, get("/r")).await.status,
                        StatusCode::BAD_GATEWAY,
                        "{}",
                        callback.url()
                    );
                }
                let refused = Setup::to(base(&upstream, "http"))
                    .with_chain(
                        &["auth"],
                        vec![Provider::new(
                            "identity",
                            "auth",
                            [format!("http://{}/", closed_port())],
                        )],
                    )
                    .gateway();
                assert_eq!(
                    send(&refused, get("/r")).await.status,
                    StatusCode::BAD_GATEWAY
                );
                assert_eq!(upstream.observed.requests.get(), 0);
            })
            .await;
    }
}

mod balancing {
    use super::*;

    #[tokio::test]
    async fn callbacks_are_spread_by_replica_weight() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let light = Callback::approving().await;
                let heavy = Callback::approving().await;
                let mut identity = Provider::new("identity", "auth", []);
                identity.replicas = vec![
                    ("light".into(), light.url(), 1, "current"),
                    ("heavy".into(), heavy.url(), 3, "current"),
                ];
                let gateway = Setup::to(base(&upstream, "http"))
                    .with_chain(&["auth"], vec![identity])
                    .gateway();
                for _ in 0..40 {
                    assert_eq!(send(&gateway, get("/r")).await.status, StatusCode::OK);
                }
                assert_eq!((light.calls(), heavy.calls()), (10, 30));
            })
            .await;
    }
}

/// Cases carried over from the single-binding middleware, now through a provider.
mod decisions {
    use super::*;

    #[tokio::test]
    async fn an_approval_replaces_identity_headers_and_removes_consumed_credentials() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let callback = Callback::answering(json!({
                    "decision": "approve",
                    "request_headers": {"set": {"x-user-id": "42"}, "remove": ["authorization"]},
                }))
                .await;
                let gateway = guarded(&upstream, &callback).gateway();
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
                let callback = Callback::answering(json!({
                    "decision": "approve",
                    "response_headers": {"set-cookie": "session=renewed", "x-auth": "ok"},
                }))
                .await;
                let gateway = guarded(&upstream, &callback).gateway();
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
                    json!({"set": {"vanguard-client-ip": "10.0.0.1"}}),
                    json!({"set": {"Vanguard-Anything": "x"}}),
                    json!({"remove": ["vanguard-request-id"]}),
                ] {
                    let callback = Callback::answering(
                        json!({"decision": "approve", "request_headers": edits}),
                    )
                    .await;
                    let gateway = guarded(&upstream, &callback).gateway();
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
                let callback = Callback::answering(json!({
                    "decision": "approve",
                    "request_headers": {"set": {"x-role": ["reader", "writer"]}},
                    "response_headers": {"set-cookie": ["a=1", "b=2"], "vary": ["origin", "cookie"]},
                }))
                .await;
                let gateway = guarded(&upstream, &callback).gateway();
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
}

/// gRPC through a two-middleware chain: callbacks see metadata only, and the stream keeps
/// its trailers and its cancellation.
mod grpc {
    use super::*;
    use futures_util::{StreamExt, stream};
    use http_body_util::StreamBody;
    use hyper::{HeaderMap, body::Frame};

    type Frames = StreamBody<stream::LocalBoxStream<'static, Result<Frame<Bytes>, Infallible>>>;

    /// An h2c upstream answering every call with `respond`'s frames, counting calls whose
    /// response stream is still open.
    async fn h2c_upstream(
        respond: impl Fn(Rc<Cell<i32>>) -> Frames + Clone + 'static,
    ) -> (SocketAddr, Rc<Cell<i32>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let open = Rc::new(Cell::new(0));
        let tracked = Rc::clone(&open);
        tokio::task::spawn_local(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                crate::hello::testing::read_hello(&mut stream).await;
                let respond = respond.clone();
                let tracked = Rc::clone(&tracked);
                let service = service_fn(move |_request: Request<hyper::body::Incoming>| {
                    let mut response = Response::new(respond(Rc::clone(&tracked)));
                    response
                        .headers_mut()
                        .insert("content-type", HeaderValue::from_static("application/grpc"));
                    async move { Ok::<_, Infallible>(response) }
                });
                tokio::task::spawn_local(
                    hyper::server::conn::http2::Builder::new(LocalExec)
                        .serve_connection(TokioIo::new(stream), service),
                );
            }
        });
        (addr, open)
    }

    #[derive(Clone, Copy)]
    struct LocalExec;

    impl<F: Future + 'static> hyper::rt::Executor<F> for LocalExec {
        fn execute(&self, future: F) {
            tokio::task::spawn_local(future);
        }
    }

    /// Decrements the shared count when the upstream's response stream is dropped.
    struct Open(Rc<Cell<i32>>);

    impl Open {
        fn new(count: Rc<Cell<i32>>) -> Self {
            count.set(count.get() + 1);
            Self(count)
        }
    }

    impl Drop for Open {
        fn drop(&mut self) {
            self.0.set(self.0.get() - 1);
        }
    }

    fn call(path: &str) -> Request<Bytes> {
        Request::builder()
            .version(hyper::Version::HTTP_2)
            .method("POST")
            .uri(format!("http://client.example{path}"))
            .header("content-type", "application/grpc")
            .header("te", "trailers")
            .body(Bytes::from_static(b"\0\0\0\0\0"))
            .unwrap()
    }

    async fn two_middleware(
        upstream: SocketAddr,
    ) -> (
        std::rc::Rc<crate::pipeline::RequestPipeline>,
        Callback,
        Callback,
    ) {
        let auth = Callback::approving().await;
        let audit = Callback::approving().await;
        let gateway = Setup::to(format!("grpc://{upstream}/"))
            .with_chain(
                &["auth", "audit"],
                vec![
                    Provider::new("identity", "auth", [auth.url()]),
                    Provider::new("audit-svc", "audit", [audit.url()]),
                ],
            )
            .gateway();
        (gateway, auth, audit)
    }

    #[tokio::test]
    async fn a_server_streaming_call_keeps_its_trailers() {
        LocalSet::new()
            .run_until(async {
                let (upstream, _) = h2c_upstream(|_| {
                    let mut trailers = HeaderMap::new();
                    trailers.insert("grpc-status", HeaderValue::from_static("0"));
                    let frames = (0..4)
                        .map(|_| Frame::data(Bytes::from_static(b"\0\0\0\0\x02hi")))
                        .chain([Frame::trailers(trailers)])
                        .map(Ok)
                        .collect::<Vec<_>>();
                    StreamBody::new(stream::iter(frames).boxed_local())
                })
                .await;
                let (gateway, auth, audit) = two_middleware(upstream).await;
                let response = gateway
                    .handle(call("/r/orders.v1.Orders/Watch"), crate::fixtures::client())
                    .await;
                assert_eq!(response.status(), StatusCode::OK);
                let collected = response.into_body().collect().await.unwrap();
                assert_eq!(collected.trailers().expect("trailers")["grpc-status"], "0");
                assert_eq!(collected.to_bytes().len(), 4 * 7);
                for callback in [&auth, &audit] {
                    let calls = callback.received.borrow();
                    assert_eq!(calls.len(), 1);
                    assert_eq!(calls[0].body["path"], "/r/orders.v1.Orders/Watch");
                    assert!(calls[0].raw.len() < 1024, "metadata only");
                }
            })
            .await;
    }

    #[tokio::test]
    async fn a_departing_client_cancels_the_server_stream() {
        LocalSet::new()
            .run_until(async {
                let (upstream, open) = h2c_upstream(|open| {
                    let guard = Open::new(open);
                    let endless = stream::unfold(guard, |guard| async move {
                        tokio::time::sleep(Duration::from_millis(2)).await;
                        Some((
                            Ok(Frame::data(Bytes::from_static(b"\0\0\0\0\x02hi"))),
                            guard,
                        ))
                    });
                    StreamBody::new(endless.boxed_local())
                })
                .await;
                let (gateway, _auth, _audit) = two_middleware(upstream).await;
                {
                    let response = gateway
                        .handle(call("/r/orders.v1.Orders/Watch"), crate::fixtures::client())
                        .await;
                    assert_eq!(response.status(), StatusCode::OK);
                    let mut body = response.into_body();
                    body.frame().await.expect("a first message").unwrap();
                    assert_eq!(open.get(), 1);
                }
                tokio::time::timeout(Duration::from_secs(2), async {
                    while open.get() != 0 {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("the upstream kept streaming after the client left");
            })
            .await;
    }
}

mod hellos {
    use super::*;

    #[tokio::test]
    async fn a_callback_connection_opens_with_a_hello_for_its_provider_replica() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let callback = Callback::approving().await;
                let mut identity = Provider::new("identity", "auth", []);
                identity.replicas = vec![(
                    "identity-2b1d".into(),
                    format!("http://{}/app", callback.addr),
                    1,
                    "current",
                )];
                let gateway = Setup::to(base(&upstream, "http"))
                    .with_chain(&["auth"], vec![identity])
                    .gateway();
                for _ in 0..3 {
                    assert_eq!(send(&gateway, get("/r")).await.status, StatusCode::OK);
                }
                assert_eq!(callback.calls(), 3);
                let hellos = callback.hellos.borrow();
                assert_eq!(hellos.len(), 1, "one connection, reused by every callback");
                assert_eq!(hellos[0].service, "identity@1.0.0");
                assert_eq!(hellos[0].replica, "identity-2b1d");
                assert_eq!(hellos[0].destination, callback.addr);
                // The forward's own connection names the routed service and its replica.
                let forwards = upstream.observed.hellos.borrow();
                assert_eq!(forwards.len(), 1);
                assert_eq!(forwards[0].service, "service@1.0.0");
                assert_eq!(forwards[0].replica, "replica");
            })
            .await;
    }
}

mod gateway_headers {
    use super::*;

    fn gateway_lines(body: &Value) -> Value {
        let mut lines = serde_json::Map::new();
        for (name, values) in body["header_lines"].as_object().unwrap() {
            if name.starts_with("vanguard-") {
                lines.insert(name.clone(), values.clone());
            }
        }
        Value::Object(lines)
    }

    #[tokio::test]
    async fn the_forward_carries_vanguards_facts_and_the_callback_its_payload() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let callback = Callback::approving().await;
                let gateway = guarded(&upstream, &callback).gateway();
                let request = Request::builder()
                    .uri("/r/orders?id=7")
                    .header("host", "orders.example")
                    .header("authorization", "Bearer token")
                    .body(Bytes::new())
                    .unwrap();
                let reply = send(&gateway, request).await;
                assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);

                let received = callback.received.borrow();
                let call = &received[0];
                assert_eq!(call.method, "POST");
                assert_eq!(call.authority, callback.addr.to_string());
                assert_eq!(call.path_and_query, "/_vanguard/middleware/auth");
                assert!(
                    call.gateway_headers.is_empty(),
                    "{:?}",
                    call.gateway_headers
                );
                let request_id = call.body["request_id"].as_str().unwrap();
                assert_eq!(
                    gateway_lines(&reply.body),
                    json!({
                        "vanguard-client-ip": ["192.0.2.10"],
                        "vanguard-request-id": [request_id],
                        "vanguard-route": ["route"],
                        "vanguard-listener": ["proxy"],
                    })
                );
            })
            .await;
    }

    #[tokio::test]
    async fn a_refused_connect_says_hello_to_the_replica_that_accepted() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let callback = Callback::approving().await;
                // `r0` refuses and sorts first, so the first pick dials it.
                let identity = Provider::new(
                    "identity",
                    "auth",
                    [format!("http://{}/", closed_port()), callback.url()],
                );
                let gateway = Setup::to(base(&upstream, "http"))
                    .with_chain(&["auth"], vec![identity])
                    .gateway();
                for _ in 0..3 {
                    let reply = send(&gateway, get("/r")).await;
                    assert_eq!(reply.status, StatusCode::OK);
                }
                assert_eq!(callback.calls(), 3);
                let hellos = callback.hellos.borrow();
                assert!(!hellos.is_empty());
                for hello in hellos.iter() {
                    assert_eq!(hello.replica, "r1");
                    assert_eq!(hello.service, "identity@1.0.0");
                }
            })
            .await;
    }

    #[tokio::test]
    async fn headers_middleware_sets_reach_the_upstream() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let auth = Callback::answering(json!({
                    "decision": "approve",
                    "request_headers": {"set": {"x-user-id": "u-42", "x-role": ["reader", "auditor"]}},
                }))
                .await;
                let admin = Callback::answering(json!({
                    "decision": "approve",
                    "request_headers": {"set": {"x-tenant": "t-1", "x-user-id": "u-42"}},
                }))
                .await;
                let gateway = Setup::to(base(&upstream, "http"))
                    .with_chain(
                        &["auth", "admin-only"],
                        vec![
                            Provider::new("identity", "auth", [auth.url()]),
                            Provider::new("policy", "admin-only", [admin.url()]),
                        ],
                    )
                    .gateway();
                let reply = send(&gateway, get("/r")).await;
                assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
                let lines = &reply.body["header_lines"];
                assert_eq!(lines["x-role"], json!(["reader", "auditor"]));
                assert_eq!(lines["x-user-id"], json!(["u-42"]));
                assert_eq!(lines["x-tenant"], json!(["t-1"]));
                // Both callbacks belong to the request the upstream received.
                let request_id = &lines["vanguard-request-id"][0];
                assert_eq!(&auth.received.borrow()[0].body["request_id"], request_id);
                assert_eq!(&admin.received.borrow()[0].body["request_id"], request_id);
            })
            .await;
    }

    #[tokio::test]
    async fn an_approval_cannot_set_or_remove_a_vanguard_header() {
        LocalSet::new()
            .run_until(async {
                for decision in [
                    json!({"decision": "approve", "request_headers": {"set": {"vanguard-client-ip": "10.0.0.1"}}}),
                    json!({"decision": "approve", "request_headers": {"set": {"Vanguard-Route": "admin"}}}),
                    json!({"decision": "approve", "request_headers": {"remove": ["vanguard-request-id"]}}),
                ] {
                    let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                    let callback = Callback::answering(decision.clone()).await;
                    let gateway = guarded(&upstream, &callback).gateway();
                    let reply = send(&gateway, get("/r")).await;
                    assert_eq!(reply.status, StatusCode::BAD_GATEWAY, "{decision}");
                    assert_eq!(upstream.observed.requests.get(), 0);
                }
            })
            .await;
    }

    #[tokio::test]
    async fn a_client_cannot_remove_a_header_middleware_sets() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let callback = Callback::answering(json!({
                    "decision": "approve",
                    "request_headers": {"set": {"x-user-id": "u-42"}},
                }))
                .await;
                let gateway = guarded(&upstream, &callback).gateway();
                let request = Request::builder()
                    .uri("/r")
                    .header("host", "client.example")
                    .header("connection", "keep-alive, x-user-id")
                    .header("x-user-id", "admin")
                    .body(Bytes::new())
                    .unwrap();
                let reply = send(&gateway, request).await;
                assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
                assert_eq!(reply.body["header_lines"]["x-user-id"], json!(["u-42"]));
                assert!(reply.body["header_lines"].get("keep-alive").is_none());
            })
            .await;
    }

    #[tokio::test]
    async fn listed_and_gateway_headers_never_reach_a_callback_payload() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let callback = Callback::approving().await;
                let mut identity = Provider::new("identity", "auth", [callback.url()]);
                identity.provides = vec![declaration(
                    "auth",
                    200,
                    &["authorization", "x-foo", "vanguard-client-ip", "x-kept"],
                )];
                let gateway = Setup::to(base(&upstream, "http"))
                    .with_chain(&["auth"], vec![identity])
                    .gateway();
                let request = Request::builder()
                    .uri("/r")
                    .header("host", "client.example")
                    .header("connection", "keep-alive, x-foo, Authorization")
                    .header("authorization", "Bearer t0k3n")
                    .header("x-foo", "1")
                    .header("x-kept", "2")
                    .header("Vanguard-Client-Ip", "10.9.9.9")
                    .body(Bytes::new())
                    .unwrap();
                let reply = send(&gateway, request).await;
                assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
                let received = callback.received.borrow();
                assert_eq!(received[0].body["headers"], json!({"x-kept": ["2"]}));
                assert_eq!(
                    reply.body["header_lines"]["vanguard-client-ip"],
                    json!(["192.0.2.10"])
                );
            })
            .await;
    }

    #[tokio::test]
    async fn padded_approval_values_are_forwarded_trimmed() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let callback = Callback::answering(json!({
                    "decision": "approve",
                    "request_headers": {"set": {"x-user-id": " \tu-42 \t", "x-role": [" reader", "auditor "]}},
                }))
                .await;
                let gateway = guarded(&upstream, &callback).gateway();
                let reply = send(&gateway, get("/r")).await;
                assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
                let lines = &reply.body["header_lines"];
                assert_eq!(lines["x-user-id"], json!(["u-42"]));
                assert_eq!(lines["x-role"], json!(["reader", "auditor"]));
            })
            .await;
    }

    #[tokio::test]
    async fn without_a_key_no_provider_is_dialed() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let callback = Callback::approving().await;
                let gateway = Setup {
                    signing_key: None,
                    ..guarded(&upstream, &callback)
                }
                .gateway();
                let reply = send(&gateway, get("/r")).await;
                assert_eq!(reply.status, StatusCode::SERVICE_UNAVAILABLE);
                assert_eq!(
                    reply.body,
                    json!({"message": "The gateway has no signing key"})
                );
                assert_eq!(callback.calls(), 0);
                assert_eq!(upstream.observed.accepted.get(), 0);
            })
            .await;
    }
}

/// `x-internal*` headers: middleware may send them to later middleware and the upstream,
/// and no client ever sends or receives one.
mod internal_headers {
    use super::*;

    fn internal_names(headers: &hyper::HeaderMap) -> Vec<&str> {
        headers
            .keys()
            .map(|name| name.as_str())
            .filter(|name| name.starts_with("x-internal"))
            .collect()
    }

    #[tokio::test]
    async fn a_clients_internal_headers_reach_neither_a_callback_nor_the_upstream() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let callback = Callback::approving().await;
                let mut identity = Provider::new("identity", "auth", [callback.url()]);
                identity.provides = vec![declaration(
                    "auth",
                    200,
                    &["x-internal-user", "x-internal", "x-kept"],
                )];
                let gateway = Setup::to(base(&upstream, "http"))
                    .with_chain(&["auth"], vec![identity])
                    .gateway();
                let request = Request::builder()
                    .uri("/r")
                    .header("host", "client.example")
                    .header("X-Internal-User", "root")
                    .header("X-INTERNAL", "bare")
                    .header("x-kept", "1")
                    .body(Bytes::new())
                    .unwrap();
                let reply = send(&gateway, request).await;
                assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
                assert_eq!(
                    callback.received.borrow()[0].body["headers"],
                    json!({"x-kept": ["1"]})
                );
                let lines = reply.body["header_lines"].as_object().unwrap();
                assert!(lines.get("x-internal-user").is_none(), "{lines:?}");
                assert!(lines.get("x-internal").is_none(), "{lines:?}");
            })
            .await;
    }

    #[tokio::test]
    async fn internal_headers_middleware_sets_reach_later_middleware_and_the_upstream() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let auth = Callback::answering(json!({
                    "decision": "approve",
                    "request_headers": {"set": {
                        "x-internal-user": "u-42",
                        "X-Internal-Roles": ["reader", "auditor"],
                        "x-internal-session": "s-1",
                    }},
                }))
                .await;
                let audit = Callback::answering(json!({
                    "decision": "approve",
                    "request_headers": {"remove": ["x-internal-session"]},
                }))
                .await;
                let mut audit_provider = Provider::new("audit-svc", "audit", [audit.url()]);
                audit_provider.provides = vec![declaration(
                    "audit",
                    200,
                    &["x-internal-user", "x-internal-roles", "x-internal-session"],
                )];
                let gateway = Setup::to(base(&upstream, "http"))
                    .with_chain(
                        &["auth", "audit"],
                        vec![
                            Provider::new("identity", "auth", [auth.url()]),
                            audit_provider,
                        ],
                    )
                    .gateway();
                let request = Request::builder()
                    .uri("/r")
                    .header("host", "client.example")
                    .header("x-internal-user", "spoofed")
                    .body(Bytes::new())
                    .unwrap();
                let reply = send(&gateway, request).await;
                assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
                assert_eq!(
                    audit.received.borrow()[0].body["headers"],
                    json!({
                        "x-internal-user": ["u-42"],
                        "x-internal-roles": ["reader", "auditor"],
                        "x-internal-session": ["s-1"],
                    })
                );
                let lines = &reply.body["header_lines"];
                assert_eq!(lines["x-internal-user"], json!(["u-42"]));
                assert_eq!(lines["x-internal-roles"], json!(["reader", "auditor"]));
                assert!(lines.get("x-internal-session").is_none(), "{lines}");
                assert_eq!(internal_names(&reply.headers), Vec::<&str>::new());
            })
            .await;
    }

    /// An approval's internal response headers never reach the client, whether the
    /// upstream answered or the gateway answered locally; its other headers and every
    /// cookie do.
    #[tokio::test]
    async fn approved_internal_response_headers_never_reach_the_client() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let callback = Callback::answering(json!({
                    "decision": "approve",
                    "response_headers": {
                        "x-internal-session": "s-1",
                        "X-Internal-Debug": "d",
                        "x-auth": "ok",
                        "set-cookie": ["a=1", "b=2"],
                    },
                }))
                .await;
                for (url, status) in [
                    (base(&upstream, "http"), StatusCode::OK),
                    (
                        format!("http://{}/", closed_port()),
                        StatusCode::BAD_GATEWAY,
                    ),
                ] {
                    let gateway = Setup::to(url)
                        .with_chain(
                            &["auth"],
                            vec![Provider::new("identity", "auth", [callback.url()])],
                        )
                        .gateway();
                    let reply = send(&gateway, get("/r")).await;
                    assert_eq!(reply.status, status, "{:?}", reply.body);
                    assert_eq!(
                        internal_names(&reply.headers),
                        Vec::<&str>::new(),
                        "{status}"
                    );
                    assert_eq!(reply.headers["x-auth"], "ok", "{status}");
                    let cookies: Vec<_> = reply.headers.get_all("set-cookie").iter().collect();
                    assert_eq!(cookies, ["a=1", "b=2"], "{status}");
                }
            })
            .await;
    }

    #[tokio::test]
    async fn a_respond_keeps_its_headers_except_internal_ones() {
        LocalSet::new()
            .run_until(async {
                let upstream = TestUpstream::start(Speaks::Http1, Duration::ZERO).await;
                let callback = Callback::answering(json!({
                    "decision": "respond",
                    "status": 401,
                    "headers": {
                        "x-internal-reason": "expired",
                        "X-INTERNAL-User": "u-42",
                        "www-authenticate": "Bearer",
                        "set-cookie": "session=; Max-Age=0",
                    },
                    "body": "{\"message\":\"unauthorized\"}",
                }))
                .await;
                let gateway = guarded(&upstream, &callback).gateway();
                let reply = send(&gateway, get("/r")).await;
                assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
                assert_eq!(internal_names(&reply.headers), Vec::<&str>::new());
                assert_eq!(reply.headers["www-authenticate"], "Bearer");
                assert_eq!(reply.headers["set-cookie"], "session=; Max-Age=0");
                assert_eq!(reply.body, json!({"message": "unauthorized"}));
                assert_eq!(upstream.observed.requests.get(), 0);
            })
            .await;
    }
}
