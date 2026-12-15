//! Sending through proxy instances chosen by the directory, with retries on connection
//! failures only.

mod support;

use http_body_util::BodyExt;
use hyper::{Request, StatusCode, body::Bytes};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use support::{FakeAdmin, instance, named_server, options, refusing_address};
use tokio::{io::AsyncReadExt, net::TcpListener};
use vanguard_sdk::{DiscoveryError, GatewayHttp, ProxyDirectory};

fn post(body: &'static str) -> Request<Bytes> {
    Request::post("/orders?id=7")
        .header("host", "orders.internal")
        .body(Bytes::from_static(body.as_bytes()))
        .unwrap()
}

#[tokio::test]
async fn a_refused_connection_moves_the_request_to_another_instance() {
    let refused = refusing_address().await;
    let (live, served) = named_server("live").await;
    let admin = FakeAdmin::start(vec![
        instance("stopped", "us-west", refused),
        instance("running", "us-west", live),
    ])
    .await;
    let gateway =
        GatewayHttp::new(ProxyDirectory::new(&admin.url, options(Some("us-west"))).unwrap());
    for _ in 0..20 {
        let response = gateway.send(post("payload")).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["x-server"], "live");
        let body = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(body, "live:payload", "the body is sent again on retry");
    }
    assert_eq!(
        served.load(Ordering::SeqCst),
        20,
        "every request delivered once"
    );
}

#[tokio::test]
async fn errors_after_connecting_are_returned_without_a_retry() {
    // Accepts, reads the request, and closes without answering.
    let broken = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let broken_addr = broken.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&accepted);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = broken.accept().await {
            counter.fetch_add(1, Ordering::SeqCst);
            let mut buffer = [0; 1024];
            let _ = stream.read(&mut buffer).await;
        }
    });
    let (live, served) = named_server("live").await;
    let admin = FakeAdmin::start(vec![
        instance("broken", "us-west", broken_addr),
        instance("running", "us-west", live),
    ])
    .await;
    let gateway =
        GatewayHttp::new(ProxyDirectory::new(&admin.url, options(Some("us-west"))).unwrap());
    let mut failures = 0;
    for _ in 0..30 {
        match gateway.send(post("once")).await {
            Ok(response) => assert_eq!(response.status(), StatusCode::OK),
            Err(DiscoveryError::Request(_)) => failures += 1,
            Err(other) => panic!("unexpected error: {other}"),
        }
    }
    let accepted = accepted.load(Ordering::SeqCst);
    assert!(failures > 0, "the broken instance was never picked");
    assert_eq!(
        failures, accepted,
        "each failure reached exactly one instance"
    );
    assert_eq!(
        served.load(Ordering::SeqCst),
        30 - failures,
        "no failed request was resent"
    );
}

#[tokio::test]
async fn when_no_instance_accepts_the_last_connect_error_is_returned() {
    let admin = FakeAdmin::start(vec![
        instance("a", "us-west", refusing_address().await),
        instance("b", "us-west", refusing_address().await),
    ])
    .await;
    let gateway =
        GatewayHttp::new(ProxyDirectory::new(&admin.url, options(Some("us-west"))).unwrap());
    match gateway.send(post("lost")).await {
        Err(DiscoveryError::Unreachable { attempts, .. }) => assert_eq!(attempts, 2),
        other => panic!("expected Unreachable, got {:?}", other.map(|r| r.status())),
    }
}
