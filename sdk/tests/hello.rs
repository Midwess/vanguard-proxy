//! `vanguard_sdk::serve` and `incoming` over real TCP connections: what a connection hello
//! opens, what closes the connection, and the key refetch.

mod support;

use axum::{Extension, Router, routing::get};
use http_body_util::{BodyExt, Empty};
use hyper::{
    Request, StatusCode,
    body::Bytes,
    client::conn::{http1, http2},
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::{net::SocketAddr, time::Duration};
use support::{SigningAdmin, TestSigner, unix_now};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use vanguard_sdk::{ConnectionHello, HelloVerifier, VanguardListener};

/// Writes a connection's first bytes from its source and destination.
type MakeHello = Box<dyn FnOnce(SocketAddr, SocketAddr) -> Vec<u8>>;

/// An app answering `GET /hello` with what the connection's hello said.
fn app() -> Router {
    Router::new().route(
        "/hello",
        get(|Extension(hello): Extension<ConnectionHello>| async move {
            format!(
                "{}@{} {} k={} from {}",
                hello.service(),
                hello.version(),
                hello.replica_id(),
                hello.key_generation(),
                hello.gateway()
            )
        }),
    )
}

/// Serves [`app`] with `verifier` and returns its address.
async fn serving(verifier: HelloVerifier) -> SocketAddr {
    serving_app(app(), verifier).await
}

async fn serving_app(app: Router, verifier: HelloVerifier) -> SocketAddr {
    let listener = VanguardListener::bind("127.0.0.1:0", verifier)
        .await
        .unwrap();
    let addr = listener.local_addr();
    tokio::spawn(vanguard_sdk::serve(listener, app));
    addr
}

async fn orders(admin: &SigningAdmin) -> HelloVerifier {
    admin
        .hello_verifier("orders", "1.8.0", "orders-7f9c", &[])
        .await
}

/// Connects to `addr` and writes the bytes `hello` makes for the connection's endpoints.
async fn connect_with(
    addr: SocketAddr,
    hello: impl FnOnce(SocketAddr, SocketAddr) -> Vec<u8>,
) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let source = stream.local_addr().unwrap();
    stream.write_all(&hello(source, addr)).await.unwrap();
    stream
}

/// A connection opened the way Vanguard opens one for `orders@1.8.0` replica `orders-7f9c`.
async fn vanguard_connection(signer: &TestSigner, addr: SocketAddr) -> TcpStream {
    connect_with(addr, |source, destination| {
        signer.hello(
            source,
            destination,
            "orders@1.8.0",
            "orders-7f9c",
            unix_now(),
        )
    })
    .await
}

async fn get_http1(stream: TcpStream) -> hyper::Result<(StatusCode, String)> {
    let (mut sender, connection) = http1::handshake(TokioIo::new(stream)).await?;
    tokio::spawn(connection);
    let response = sender
        .send_request(
            Request::get("/hello")
                .header("host", "orders")
                .body(Empty::<Bytes>::new())
                .unwrap(),
        )
        .await?;
    let status = response.status();
    let body = response.into_body().collect().await?.to_bytes();
    Ok((status, String::from_utf8(body.to_vec()).unwrap()))
}

/// Reads until the server closes the connection; returns what it sent first.
async fn closed_by_server(mut stream: TcpStream) -> Vec<u8> {
    let mut received = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut received))
        .await
        .expect("the server closes the connection")
        .ok();
    received
}

#[tokio::test]
async fn an_http1_connection_with_a_valid_hello_is_served_with_it() {
    let signer = TestSigner::rfc8032();
    let admin = SigningAdmin::start(vec![signer.published()]).await;
    let addr = serving(orders(&admin).await).await;
    let stream = vanguard_connection(&signer, addr).await;
    let source = stream.local_addr().unwrap();
    let (status, body) = get_http1(stream).await.unwrap();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, format!("orders@1.8.0 orders-7f9c k=1 from {source}"));
}

#[tokio::test]
async fn an_h2c_connection_with_a_valid_hello_is_served_with_it() {
    let signer = TestSigner::rfc8032();
    let admin = SigningAdmin::start(vec![signer.published()]).await;
    let addr = serving(orders(&admin).await).await;
    let stream = vanguard_connection(&signer, addr).await;
    let (mut sender, connection) = http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(connection);
    // Two requests on the one connection, the way Vanguard multiplexes gRPC calls.
    for _ in 0..2 {
        let response = sender
            .send_request(
                Request::get(format!("http://{addr}/hello"))
                    .body(Empty::<Bytes>::new())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        assert!(body.starts_with(b"orders@1.8.0 orders-7f9c"), "{body:?}");
    }
}

/// What the SDK writes before it closes a connection whose hello failed the check with
/// `reason`: the refusal signature, format 1, and the reason code.
fn refusal(reason: u8) -> Vec<u8> {
    let mut refusal = b"\r\n\r\n\0\r\nREFUSE\n\x01".to_vec();
    refusal.push(reason);
    refusal
}

#[tokio::test]
async fn a_connection_without_a_valid_hello_is_refused_before_any_http() {
    let signer = TestSigner::rfc8032();
    let stranger = TestSigner::generate(1);
    let admin = SigningAdmin::start(vec![signer.published()]).await;
    let addr = serving(
        orders(&admin)
            .await
            .with_timeout(Duration::from_millis(300)),
    )
    .await;
    let now = unix_now();
    // Each case with the reason code its refusal carries.
    let cases: Vec<(&str, u8, MakeHello)> = vec![
        (
            "plain HTTP",
            2,
            Box::new(|_, _| b"GET /hello HTTP/1.1\r\nhost: orders\r\n\r\n".to_vec()),
        ),
        ("garbage", 2, Box::new(|_, _| vec![0x16; 64])),
        (
            "another key",
            7,
            Box::new(move |source, destination| {
                stranger.hello(source, destination, "orders@1.8.0", "orders-7f9c", now)
            }),
        ),
        (
            "another replica",
            10,
            Box::new({
                let signer = TestSigner::rfc8032();
                move |source, destination| {
                    signer.hello(source, destination, "orders@1.8.0", "orders-0000", now)
                }
            }),
        ),
        (
            "another version",
            9,
            Box::new({
                let signer = TestSigner::rfc8032();
                move |source, destination| {
                    signer.hello(source, destination, "orders@1.9.0", "orders-7f9c", now)
                }
            }),
        ),
        (
            "another source",
            11,
            Box::new({
                let signer = TestSigner::rfc8032();
                move |source: SocketAddr, destination| {
                    let moved = SocketAddr::new(source.ip(), source.port().wrapping_add(1));
                    signer.hello(moved, destination, "orders@1.8.0", "orders-7f9c", now)
                }
            }),
        ),
        (
            "another destination",
            12,
            Box::new({
                let signer = TestSigner::rfc8032();
                move |source, destination: SocketAddr| {
                    let moved =
                        SocketAddr::new(destination.ip(), destination.port().wrapping_add(1));
                    signer.hello(source, moved, "orders@1.8.0", "orders-7f9c", now)
                }
            }),
        ),
        (
            "a stale hello",
            8,
            Box::new({
                let signer = TestSigner::rfc8032();
                move |source, destination| {
                    signer.hello(source, destination, "orders@1.8.0", "orders-7f9c", now - 60)
                }
            }),
        ),
        (
            "an oversized header",
            3,
            Box::new(move |source, destination| {
                let mut header = TestSigner::rfc8032().hello(
                    source,
                    destination,
                    "orders@1.8.0",
                    "orders-7f9c",
                    now,
                )[..16]
                    .to_vec();
                header[14..16].copy_from_slice(&4000u16.to_be_bytes());
                header
            }),
        ),
        ("a slow hello", 1, Box::new(|_, _| b"\r\n\r\n\0".to_vec())),
    ];
    for (case, reason, hello) in cases {
        let mut stream = connect_with(addr, hello).await;
        let started = std::time::Instant::now();
        if case != "a slow hello" {
            // A request after the preamble is never answered.
            let _ = stream
                .write_all(b"GET /hello HTTP/1.1\r\nhost: orders\r\n\r\n")
                .await;
        }
        let received = closed_by_server(stream).await;
        if case == "a slow hello" {
            assert!(started.elapsed() >= Duration::from_millis(250), "{case}");
        }
        // The refusal and nothing else: no HTTP was read or answered.
        assert_eq!(
            received,
            refusal(reason),
            "{case}: {:?}",
            String::from_utf8_lossy(&received)
        );
    }
    // A peer that closes without a byte, like a TCP health probe, gets nothing.
    let probe = TcpStream::connect(addr).await.unwrap();
    let (mut read, write) = probe.into_split();
    drop(write);
    let mut received = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(5), read.read_to_end(&mut received)).await;
    assert!(received.is_empty(), "{received:?}");
    // A valid connection still works afterwards.
    let (status, _) = get_http1(vanguard_connection(&TestSigner::rfc8032(), addr).await)
        .await
        .unwrap();
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn an_unknown_generation_is_accepted_after_one_key_refetch() {
    let first = TestSigner::rfc8032();
    let second = TestSigner::generate(2);
    let admin = SigningAdmin::start(vec![first.published()]).await;
    let addr = serving(orders(&admin).await).await;
    *admin.state.keys.lock().unwrap() = vec![first.published(), second.published()];
    let (status, body) = get_http1(vanguard_connection(&second, addr).await)
        .await
        .unwrap();
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("k=2"), "{body}");
    assert_eq!(admin.key_requests(), 1);
    // Known now: no further admin call.
    get_http1(vanguard_connection(&second, addr).await)
        .await
        .unwrap();
    assert_eq!(admin.key_requests(), 1);
}

/// A hello signed by `signer` for `orders@1.8.0` replica `orders-7f9c` from `source`.
fn verify_from(
    verifier: &HelloVerifier,
    signer: &TestSigner,
    source: SocketAddr,
) -> impl Future<Output = Result<ConnectionHello, vanguard_sdk::HelloError>> + 'static {
    let destination = SocketAddr::from(([10, 0, 0, 9], 8080));
    let hello = signer.hello(
        source,
        destination,
        "orders@1.8.0",
        "orders-7f9c",
        unix_now(),
    );
    let verifier = verifier.clone();
    async move { verifier.verify(&hello, source, destination).await }
}

#[tokio::test]
async fn concurrent_hellos_of_a_new_generation_all_wait_for_one_fetch() {
    let first = TestSigner::rfc8032();
    let second = TestSigner::generate(2);
    let admin = SigningAdmin::start(vec![first.published()]).await;
    let verifier = orders(&admin).await;
    *admin.state.keys.lock().unwrap() = vec![first.published(), second.published()];
    admin
        .state
        .delay_ms
        .store(100, std::sync::atomic::Ordering::SeqCst);
    let checks: Vec<_> = (0..50u16)
        .map(|index| {
            let source = SocketAddr::from(([10, 0, 0, 5], 40_000 + index));
            tokio::spawn(verify_from(&verifier, &second, source))
        })
        .collect();
    for (index, check) in checks.into_iter().enumerate() {
        let hello = check.await.unwrap();
        assert_eq!(
            hello.map(|hello| hello.key_generation()),
            Ok(2),
            "hello {index}"
        );
    }
    assert_eq!(admin.key_requests(), 1);
}

#[tokio::test]
async fn a_bogus_generation_does_not_delay_a_real_rotation() {
    let first = TestSigner::rfc8032();
    let admin = SigningAdmin::start(vec![first.published()]).await;
    let verifier = orders(&admin).await;
    let source = SocketAddr::from(([10, 0, 0, 5], 40_000));
    // Any peer can name a generation; one newer than any known is fetched once.
    let bogus = TestSigner::generate(999);
    assert_eq!(
        verify_from(&verifier, &bogus, source).await.unwrap_err(),
        vanguard_sdk::HelloError::UnknownKey(999)
    );
    assert_eq!(admin.key_requests(), 1);
    // Again within the interval: not fetched again.
    verify_from(&verifier, &bogus, source).await.unwrap_err();
    assert_eq!(admin.key_requests(), 1);
    // A generation no newer than the newest known is never fetched.
    let older = TestSigner::generate(0);
    assert_eq!(
        verify_from(&verifier, &older, source).await.unwrap_err(),
        vanguard_sdk::HelloError::UnknownKey(0)
    );
    assert_eq!(admin.key_requests(), 1);
    // The gateway rotates: the new generation is fetched at once and accepted.
    let second = TestSigner::generate(2);
    *admin.state.keys.lock().unwrap() = vec![first.published(), second.published()];
    let hello = verify_from(&verifier, &second, source).await.unwrap();
    assert_eq!(hello.key_generation(), 2);
    assert_eq!(admin.key_requests(), 2);
}

#[tokio::test]
async fn shutdown_stops_accepting_and_returns_once_connections_close() {
    let signer = TestSigner::rfc8032();
    let admin = SigningAdmin::start(vec![signer.published()]).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let served = tokio::spawn(vanguard_sdk::serve_on_with_shutdown(
        listener,
        orders(&admin).await,
        app(),
        async {
            let _ = stopped.await;
        },
    ));
    get_http1(vanguard_connection(&signer, addr).await)
        .await
        .unwrap();
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), served)
        .await
        .expect("shutdown completes")
        .unwrap()
        .unwrap();
    assert!(
        TcpStream::connect(addr).await.is_err(),
        "the listener is closed"
    );
}

#[cfg(feature = "tonic-server")]
#[tokio::test]
async fn a_tonic_server_gets_only_verified_connections_with_their_hello() {
    use std::convert::Infallible;
    let signer = TestSigner::rfc8032();
    let admin = SigningAdmin::start(vec![signer.published()]).await;
    let listener = VanguardListener::bind("127.0.0.1:0", orders(&admin).await)
        .await
        .unwrap();
    let addr = listener.local_addr();
    let incoming = listener.incoming();
    // A bare service standing in for generated gRPC code: it answers with the hello.
    let service = tower::service_fn(|request: http::Request<tonic::body::Body>| async move {
        let hello = request.extensions().get::<ConnectionHello>().cloned();
        let body = hello.map_or("none".to_owned(), |hello| hello.service().to_owned());
        Ok::<_, Infallible>(http::Response::new(tonic::body::Body::new(
            http_body_util::Full::new(Bytes::from(body))
                .map_err(|never: Infallible| match never {}),
        )))
    });
    tokio::spawn(
        tonic::transport::Server::builder()
            .layer(vanguard_sdk::RequireHelloLayer)
            .serve_with_incoming(service, incoming),
    );

    let stream = vanguard_connection(&signer, addr).await;
    let (mut sender, connection) = http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(connection);
    let response = sender
        .send_request(
            Request::post(format!("http://{addr}/orders.v1.Orders/Get"))
                .header("content-type", "application/grpc")
                .body(Empty::<Bytes>::new())
                .unwrap(),
        )
        .await
        .unwrap();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body, "orders");

    let mut refused = connect_with(addr, |_, _| b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec()).await;
    let mut received = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), refused.read_to_end(&mut received))
        .await
        .expect("closed")
        .ok();
    assert_eq!(received, refusal(2), "refused as not a PROXY v2 header");
}

/// Counts the requests that reach the handler.
fn counting_app(reached: &std::sync::Arc<std::sync::atomic::AtomicUsize>) -> Router {
    let reached = std::sync::Arc::clone(reached);
    Router::new().route(
        "/hello",
        get(move |hello: Option<Extension<ConnectionHello>>| {
            let reached = std::sync::Arc::clone(&reached);
            async move {
                reached.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                hello.map_or("none".to_owned(), |Extension(hello)| {
                    hello.service().to_owned()
                })
            }
        }),
    )
}

#[tokio::test]
async fn a_request_on_an_unverified_connection_never_reaches_a_handler() {
    let signer = TestSigner::rfc8032();
    let admin = SigningAdmin::start(vec![signer.published()]).await;
    let reached = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    // Through `serve`.
    let addr = serving_app(counting_app(&reached), orders(&admin).await).await;
    for first in [
        &b"GET /hello HTTP/1.1\r\nhost: x\r\n\r\n"[..],
        b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n",
    ] {
        let stream = connect_with(addr, |_, _| first.to_vec()).await;
        assert_eq!(closed_by_server(stream).await, refusal(2));
    }
    assert_eq!(reached.load(std::sync::atomic::Ordering::SeqCst), 0);
    // The layer alone, on a plain axum listener: `403`, and the handler never runs.
    let plain = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let plain_addr = plain.local_addr().unwrap();
    let guarded = counting_app(&reached).layer(vanguard_sdk::RequireHelloLayer);
    tokio::spawn(async move { axum::serve(plain, guarded).await });
    let stream = TcpStream::connect(plain_addr).await.unwrap();
    let (status, _) = get_http1(stream).await.unwrap();
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(reached.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[tokio::test]
async fn every_keep_alive_request_on_a_verified_connection_carries_the_hello() {
    let signer = TestSigner::rfc8032();
    let admin = SigningAdmin::start(vec![signer.published()]).await;
    let reached = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let addr = serving_app(counting_app(&reached), orders(&admin).await).await;
    let stream = vanguard_connection(&signer, addr).await;
    let (mut sender, connection) = http1::handshake(TokioIo::new(stream)).await.unwrap();
    tokio::spawn(connection);
    for _ in 0..3 {
        sender.ready().await.unwrap();
        let response = sender
            .send_request(
                Request::get("/hello")
                    .header("host", "orders")
                    .body(Empty::<Bytes>::new())
                    .unwrap(),
            )
            .await
            .unwrap();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(body, "orders");
    }
    assert_eq!(reached.load(std::sync::atomic::Ordering::SeqCst), 3);
}

#[tokio::test]
async fn the_listener_yields_only_verified_connections() {
    let signer = TestSigner::rfc8032();
    let admin = SigningAdmin::start(vec![signer.published()]).await;
    let mut listener = VanguardListener::bind("127.0.0.1:0", orders(&admin).await)
        .await
        .unwrap();
    let addr = listener.local_addr();
    let garbage = connect_with(addr, |_, _| vec![0x16; 64]).await;
    let valid = vanguard_connection(&signer, addr).await;
    let source = valid.local_addr().unwrap();
    let (stream, hello) = listener.accept().await.unwrap();
    assert_eq!(stream.peer_addr().unwrap(), source);
    assert_eq!(stream.hello().replica_id(), "orders-7f9c");
    assert_eq!(hello.service(), "orders");
    assert_eq!(closed_by_server(garbage).await, refusal(2));
    assert_eq!(listener.refused(), 1);
}

#[tokio::test]
async fn slow_and_oversized_preambles_do_not_hold_up_other_connections() {
    let signer = TestSigner::rfc8032();
    let admin = SigningAdmin::start(vec![signer.published()]).await;
    // Slow peers wait out the default 3 s timeout; the valid connection must not.
    let addr = serving(orders(&admin).await).await;
    let mut slow = Vec::new();
    for _ in 0..16 {
        slow.push(connect_with(addr, |_, _| b"\r\n\r\n".to_vec()).await);
    }
    let oversized = connect_with(addr, |source, destination| {
        let mut header = signer.hello(
            source,
            destination,
            "orders@1.8.0",
            "orders-7f9c",
            unix_now(),
        )[..16]
            .to_vec();
        header[14..16].copy_from_slice(&60_000u16.to_be_bytes());
        header
    })
    .await;
    let started = std::time::Instant::now();
    let (status, _) = get_http1(vanguard_connection(&signer, addr).await)
        .await
        .unwrap();
    assert_eq!(status, StatusCode::OK);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(closed_by_server(oversized).await, refusal(3));
    drop(slow);
}
