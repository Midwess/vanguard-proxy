//! `VANGUARD_MAX_CONNECTIONS` through real sockets: the limit covers the cleartext and
//! HTTPS listeners together, idle keep-alive connections of every kind hold their place,
//! and a client over the limit waits, unanswered, until a connection closes.

use crate::{
    Gateway, ProxyConfig,
    routing::Snapshot,
    tls::testing::{TestCa, connect},
};
use http_body_util::{BodyExt, Empty};
use hyper::{Request, StatusCode, body::Bytes, client::conn};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::{error::Error, net::SocketAddr, num::NonZeroUsize, time::Duration};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
use vanguard_config::{TlsListenerConfig, TlsSettings};
use vanguard_postgres::{models::routes, routing::SnapshotRows};

type TestResult = Result<(), Box<dyn Error>>;

/// Idle connections of each kind the test holds open at once.
const EACH: usize = 40;

/// One catch-all route without replicas: every request is answered `503` locally.
fn snapshot() -> Snapshot {
    Snapshot::compile(SnapshotRows {
        revision: 1,
        services: vec![crate::fixtures::service()],
        routes: vec![routes::Model {
            id: "capacity".into(),
            name: "capacity".into(),
            path_prefix: Some("/".into()),
            listeners: Vec::new(),
            ..crate::fixtures::route()
        }],
        signing_key: Some(crate::fixtures::signing_key_row()),
        ..Default::default()
    })
    .unwrap()
}

/// What an idle client keeps: the request side of its connection.
enum Held {
    Http1(conn::http1::SendRequest<Empty<Bytes>>),
    Http2(conn::http2::SendRequest<Empty<Bytes>>),
}

/// Sends one request on a new HTTP/1.1 connection over `stream`, reads the answer, and
/// keeps the connection.
async fn http1(
    stream: impl hyper::rt::Read + hyper::rt::Write + Unpin + Send + 'static,
) -> Result<Held, Box<dyn Error>> {
    let (mut client, connection) = conn::http1::handshake(stream).await?;
    tokio::spawn(connection);
    let request = Request::builder()
        .uri("/held")
        .header("host", "gateway.test")
        .body(Empty::new())?;
    let response = client.send_request(request).await?;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    response.into_body().collect().await?;
    Ok(Held::Http1(client))
}

/// The same over h2c.
async fn h2c(addr: SocketAddr) -> Result<Held, Box<dyn Error>> {
    let stream = TokioIo::new(TcpStream::connect(addr).await?);
    let (mut client, connection) = conn::http2::handshake(TokioExecutor::new(), stream).await?;
    tokio::spawn(connection);
    let request = Request::builder()
        .uri("http://gateway.test/held")
        .body(Empty::new())?;
    let response = client.send_request(request).await?;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    response.into_body().collect().await?;
    Ok(Held::Http2(client))
}

/// A raw HTTP/1.1 request on a new cleartext connection; the answer is read later.
async fn waiting_request(addr: SocketAddr) -> std::io::Result<TcpStream> {
    let mut stream = TcpStream::connect(addr).await?;
    stream
        .write_all(b"GET /waiting HTTP/1.1\r\nhost: gateway.test\r\n\r\n")
        .await?;
    Ok(stream)
}

/// Whether a response head arrives on `stream` within `wait`.
async fn answered(stream: &mut TcpStream, wait: Duration) -> bool {
    let mut head = [0; 12];
    matches!(timeout(wait, stream.read_exact(&mut head)).await, Ok(Ok(_)))
        && head.starts_with(b"HTTP/1.1 503")
}

async fn probe(cleartext: SocketAddr, https: SocketAddr, ca: &TestCa) -> TestResult {
    let tls = ca.client(&[b"http/1.1"]);
    let mut held = Vec::new();
    for _ in 0..EACH {
        held.push(http1(TokioIo::new(TcpStream::connect(cleartext).await?)).await?);
        held.push(h2c(cleartext).await?);
        let stream = connect(&tls, https, "gateway.test").await?;
        held.push(http1(TokioIo::new(stream)).await?);
    }
    assert_eq!(held.len(), 3 * EACH);

    // At the limit: the kernel accepts the TCP connection, but the gateway reads nothing
    // from it, on either listener.
    let mut waiting = waiting_request(cleartext).await?;
    assert!(!answered(&mut waiting, Duration::from_millis(300)).await);
    let handshake = timeout(
        Duration::from_millis(300),
        connect(&tls, https, "gateway.test"),
    )
    .await;
    assert!(handshake.is_err(), "the TLS handshake waits at the limit");

    // One idle connection closing, of any kind, lets one waiting client in.
    match held.pop() {
        Some(Held::Http1(client)) => drop(client),
        Some(Held::Http2(client)) => drop(client),
        None => unreachable!(),
    }
    assert!(answered(&mut waiting, Duration::from_secs(5)).await);
    drop(waiting);
    let stream = timeout(Duration::from_secs(5), connect(&tls, https, "gateway.test")).await??;
    drop(http1(TokioIo::new(stream)).await?);
    drop(held);
    Ok(())
}

#[tokio::test]
async fn the_connection_limit_covers_every_listener_and_kind() -> TestResult {
    let dir = TempDir::new()?;
    let ca = TestCa::new();
    let (default, _) = ca.issue(dir.path(), "default", &["gateway.test"]);
    let config = ProxyConfig {
        proxy_addr: ([127, 0, 0, 1], 0).into(),
        admin_addr: None,
        max_connections: NonZeroUsize::new(3 * EACH).unwrap(),
        tls: TlsSettings {
            listener: Some(TlsListenerConfig {
                addr: ([127, 0, 0, 1], 0).into(),
                default_certificate: Some(default),
                certificates: Vec::new(),
            }),
            upstream_ca_bundle: None,
        },
        ..ProxyConfig::default()
    };
    let gateway = Gateway::bind(&config).await?;
    let cleartext = gateway.proxy_addr()?;
    let https = gateway.https_addr()?.expect("an HTTPS listener");
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    timeout(Duration::from_secs(60), async {
        tokio::try_join!(
            async {
                gateway
                    .serve(snapshot(), Default::default(), None, async {
                        let _ = stopped.await;
                        Ok(())
                    })
                    .await?;
                Ok::<(), Box<dyn Error>>(())
            },
            async {
                let result = probe(cleartext, https, &ca).await;
                let _ = stop.send(());
                result
            },
        )
    })
    .await??;
    Ok(())
}
