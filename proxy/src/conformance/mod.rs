//! Protocol conformance through the real listeners: HTTP/1.1, HTTP/2, gRPC, WebSockets,
//! and server-sent events, over cleartext and TLS, against one conformance upstream.
//!
//! Routes: `/conformance.Echo/*` goes to the upstream over h2c (`grpc://`); `/h2/*` goes
//! to it over h2c with `/h2` stripped; `/idle/*` goes over HTTP/1.1 with `/idle` stripped,
//! for a service whose read timeout is [`SHORT_READ_TIMEOUT_MS`]; everything else over
//! HTTP/1.1. Every request of these tests matches a route.

mod grpc;
mod http1;
mod http2;
mod sse;
pub(crate) mod upstream;
mod websocket;

use crate::{
    Gateway, ProxyConfig,
    routing::Snapshot,
    tls::testing::{TestCa, connect},
};
use http_body_util::{BodyExt, Full, combinators::UnsyncBoxBody};
use hyper::{
    Request, Response,
    body::{Body, Bytes, Frame, Incoming},
    client::conn::{http1 as client1, http2 as client2},
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::{
    convert::Infallible,
    error::Error,
    net::SocketAddr,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
    time::Duration,
};
use tempfile::TempDir;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    sync::mpsc,
    task::LocalSet,
    time::timeout,
};
use upstream::{ConformanceUpstream, Observed};
use vanguard_config::{TlsListenerConfig, TlsSettings};
use vanguard_postgres::{
    models::{replica_group_memberships, replica_groups, replicas, routes},
    routing::SnapshotRows,
};

pub type TestResult = Result<(), Box<dyn Error>>;

pub const SHORT_READ_TIMEOUT_MS: i32 = 300;
pub type ClientBody = UnsyncBoxBody<Bytes, Infallible>;

/// A plain or TLS connection to the gateway.
pub trait Stream: AsyncRead + AsyncWrite + Unpin + Send + 'static {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send + 'static> Stream for T {}

#[derive(Clone, Copy, Debug)]
pub enum Transport {
    Cleartext,
    Tls,
}

pub const BOTH: [Transport; 2] = [Transport::Cleartext, Transport::Tls];

pub struct Harness {
    pub cleartext: SocketAddr,
    pub https: SocketAddr,
    pub ca: TestCa,
    pub upstream: Rc<Observed>,
    stop: std::cell::Cell<Option<tokio::sync::oneshot::Sender<()>>>,
}

impl Harness {
    /// Stops the gateway before the test ends.
    pub fn stop(&self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }

    /// A connection over `transport`; over TLS, `alpn` picks the HTTP version.
    pub async fn connect(&self, transport: Transport, alpn: &[&[u8]]) -> Box<dyn Stream> {
        match transport {
            Transport::Cleartext => Box::new(TcpStream::connect(self.cleartext).await.unwrap()),
            Transport::Tls => Box::new(
                connect(&self.ca.client(alpn), self.https, "gateway.test")
                    .await
                    .unwrap(),
            ),
        }
    }

    pub async fn http1(&self, transport: Transport) -> client1::SendRequest<ClientBody> {
        let stream = self.connect(transport, &[b"http/1.1"]).await;
        let (sender, connection) = client1::handshake(TokioIo::new(stream)).await.unwrap();
        tokio::spawn(connection.with_upgrades());
        sender
    }

    pub async fn http2(&self, transport: Transport) -> client2::SendRequest<ClientBody> {
        let stream = self.connect(transport, &[b"h2"]).await;
        let (sender, connection) = client2::handshake(TokioExecutor::new(), TokioIo::new(stream))
            .await
            .unwrap();
        tokio::spawn(connection);
        sender
    }

    /// The scheme and authority clients use for absolute HTTP/2 URIs.
    pub fn base(transport: Transport) -> &'static str {
        match transport {
            Transport::Cleartext => "http://gateway.test",
            Transport::Tls => "https://gateway.test",
        }
    }
}

pub fn body(bytes: impl Into<Bytes>) -> ClientBody {
    Full::new(bytes.into()).boxed_unsync()
}

/// A request body fed frame by frame; dropping the sender ends it.
pub fn channel() -> (mpsc::Sender<Frame<Bytes>>, ClientBody) {
    let (sender, receiver) = mpsc::channel(4);
    (sender, ChannelBody(receiver).boxed_unsync())
}

struct ChannelBody(mpsc::Receiver<Frame<Bytes>>);

impl Body for ChannelBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        self.0.poll_recv(cx).map(|frame| frame.map(Ok))
    }
}

pub fn empty() -> ClientBody {
    body(Bytes::new())
}

/// The whole response body and its trailers.
pub async fn collect(response: Response<Incoming>) -> (Bytes, Option<hyper::HeaderMap>) {
    let collected = response.into_body().collect().await.unwrap();
    let trailers = collected.trailers().cloned();
    (collected.to_bytes(), trailers)
}

pub fn get(uri: &str) -> Request<ClientBody> {
    Request::builder()
        .uri(uri)
        .header("host", "gateway.test")
        .body(empty())
        .unwrap()
}

fn snapshot(upstream: SocketAddr) -> Snapshot {
    let route = |name: &str, prefix: &str, priority: i32, strip: Option<&str>| routes::Model {
        id: name.into(),
        name: name.into(),
        service_id: if name == "conf-idle" {
            "idle"
        } else {
            "service"
        }
        .into(),
        priority,
        path_prefix: Some(prefix.into()),
        strip_prefix: strip.map(Into::into),
        ..crate::fixtures::route()
    };
    let service_of = |route: &str| {
        if route == "conf-idle" {
            "idle"
        } else {
            "service"
        }
    };
    let group = |route: &str| replica_groups::Model {
        id: route.into(),
        service_id: service_of(route).into(),
        route_id: route.into(),
        name: "g".into(),
        priority: 0,
    };
    let replica = |service: &str, id: &str, scheme: &str| replicas::Model {
        readiness_path: None,
        service_id: service.into(),
        id: id.into(),
        ip: None,
        url: format!("{scheme}://{upstream}/"),
        weight: 1,
        ..crate::fixtures::replica()
    };
    let member = |replica: &str, group: &str| replica_group_memberships::Model {
        service_id: service_of(group).into(),
        replica_id: replica.into(),
        replica_group_id: group.into(),
    };
    let service = vanguard_postgres::models::services::Model {
        retries: 0,
        ..crate::fixtures::service()
    };
    Snapshot::compile(SnapshotRows {
        revision: 1,
        services: vec![
            vanguard_postgres::models::services::Model {
                id: "idle".into(),
                name: "idle".into(),
                read_timeout_ms: SHORT_READ_TIMEOUT_MS,
                ..service.clone()
            },
            service,
        ],
        routes: vec![
            route("conf-grpc", "/conformance.Echo/", 20, None),
            route("conf-h2", "/h2/", 10, Some("/h2")),
            route("conf-idle", "/idle/", 10, Some("/idle")),
            route("conf", "/", 0, None),
        ],
        replica_groups: vec![
            group("conf-grpc"),
            group("conf-h2"),
            group("conf-idle"),
            group("conf"),
        ],
        replicas: vec![
            replica("service", "h1", "http"),
            replica("service", "h2c", "grpc"),
            replica("idle", "h1-idle", "http"),
        ],
        memberships: vec![
            member("h2c", "conf-grpc"),
            member("h2c", "conf-h2"),
            member("h1-idle", "conf-idle"),
            member("h1", "conf"),
        ],
        signing_key: Some(crate::fixtures::signing_key_row()),
        ..Default::default()
    })
    .unwrap()
}

/// Runs `test` against a gateway with a cleartext and an HTTPS listener.
pub async fn with_gateway(test: impl AsyncFnOnce(&Harness) -> TestResult) -> TestResult {
    LocalSet::new()
        .run_until(async {
            let upstream = ConformanceUpstream::start().await;
            let dir = TempDir::new()?;
            let ca = TestCa::new();
            let (default, _) = ca.issue(dir.path(), "default", &["gateway.test"]);
            let config = ProxyConfig {
                proxy_addr: ([127, 0, 0, 1], 0).into(),
                admin_addr: None,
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
            let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
            let harness = Harness {
                cleartext: gateway.proxy_addr()?,
                https: gateway.https_addr()?.expect("HTTPS is enabled"),
                ca,
                upstream: Rc::clone(&upstream.observed),
                stop: std::cell::Cell::new(Some(stop)),
            };
            let serving = gateway.serve(snapshot(upstream.addr), Default::default(), None, async {
                let _ = stopped.await;
                Ok(())
            });
            let checks = async {
                let result = test(&harness).await;
                harness.stop();
                result
            };
            let (served, checked) = timeout(Duration::from_secs(60), async {
                tokio::join!(serving, checks)
            })
            .await?;
            served?;
            checked
        })
        .await
}
