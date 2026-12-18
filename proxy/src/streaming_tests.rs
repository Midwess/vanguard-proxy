//! Streaming through the real listeners: clients and upstreams over TCP.

use crate::{Gateway, ProxyConfig, routing::Snapshot};
use futures_util::{StreamExt, stream};
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::{
    HeaderMap, Request, Response, StatusCode,
    body::{Bytes, Frame, Incoming},
    client::conn,
    header::HeaderValue,
    server::conn as server,
    service::service_fn,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::{cell::Cell, convert::Infallible, error::Error, net::SocketAddr, rc::Rc, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::mpsc,
    task::LocalSet,
    time::timeout,
};
use vanguard_postgres::{
    models::{replica_group_memberships, replica_groups, replicas, routes},
    routing::SnapshotRows,
};

type TestResult = Result<(), Box<dyn Error>>;

/// A cheap, order-sensitive checksum for comparing large bodies.
fn checksum(sum: u64, bytes: &[u8]) -> u64 {
    bytes.iter().fold(sum, |sum, &byte| {
        sum.wrapping_mul(31).wrapping_add(u64::from(byte))
    })
}

/// Deterministic test bytes: chunk `index` of `size`.
fn pattern(index: usize, size: usize) -> Bytes {
    Bytes::from(
        (0..size)
            .map(|offset| ((index * 7 + offset * 13) % 251) as u8)
            .collect::<Vec<_>>(),
    )
}

/// Serves `handler` as HTTP/1.1 (or h2c) on an ephemeral port of the current `LocalSet`.
async fn upstream<F, Fut>(h2: bool, handler: F) -> SocketAddr
where
    F: Fn(Request<Incoming>) -> Fut + Clone + 'static,
    Fut: Future<
            Output = Response<
                StreamBody<stream::LocalBoxStream<'static, Result<Frame<Bytes>, Infallible>>>,
            >,
        > + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::task::spawn_local(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let handler = handler.clone();
            let service = service_fn(move |request| {
                let handler = handler.clone();
                async move { Ok::<_, Infallible>(handler(request).await) }
            });
            tokio::task::spawn_local(async move {
                crate::hello::testing::read_hello(&mut stream).await;
                let io = TokioIo::new(stream);
                let _ = if h2 {
                    server::http2::Builder::new(LocalExec)
                        .serve_connection(io, service)
                        .await
                } else {
                    server::http1::Builder::new()
                        .serve_connection(io, service)
                        .await
                };
            });
        }
    });
    addr
}

type Frames = StreamBody<stream::LocalBoxStream<'static, Result<Frame<Bytes>, Infallible>>>;

fn frames(frames: Vec<Frame<Bytes>>) -> Frames {
    StreamBody::new(stream::iter(frames.into_iter().map(Ok)).boxed_local())
}

/// Starts a gateway whose route `/s` forwards to `upstream` (`grpc` uses h2c).
async fn gateway(
    upstream: SocketAddr,
    scheme: &str,
) -> (SocketAddr, tokio::sync::oneshot::Sender<()>) {
    let config = ProxyConfig {
        proxy_addr: ([127, 0, 0, 1], 0).into(),
        admin_addr: None,
        ..ProxyConfig::default()
    };
    let gateway = Gateway::bind(&config).await.unwrap();
    let proxy = gateway.proxy_addr().unwrap();
    let snapshot = Snapshot::compile(SnapshotRows {
        revision: 1,
        services: vec![crate::fixtures::service()],
        routes: vec![routes::Model {
            id: "s".into(),
            path_prefix: Some("/s".into()),
            ..crate::fixtures::route()
        }],
        replica_groups: vec![replica_groups::Model {
            id: "g".into(),
            service_id: "service".into(),
            route_id: "s".into(),
            name: "g".into(),
            priority: 0,
        }],
        replicas: vec![replicas::Model {
            readiness_path: None,
            service_id: "service".into(),
            id: "replica".into(),
            ip: None,
            url: format!("{scheme}://{upstream}/"),
            weight: 1,
            ..crate::fixtures::replica()
        }],
        memberships: vec![replica_group_memberships::Model {
            service_id: "service".into(),
            replica_id: "replica".into(),
            replica_group_id: "g".into(),
        }],
        signing_key: Some(crate::fixtures::signing_key_row()),
        ..Default::default()
    })
    .unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    tokio::task::spawn_local(async move {
        let _ = gateway
            .serve(snapshot, Default::default(), None, async {
                let _ = stopped.await;
                Ok(())
            })
            .await;
    });
    (proxy, stop)
}

async fn http1(
    proxy: SocketAddr,
) -> conn::http1::SendRequest<
    StreamBody<stream::LocalBoxStream<'static, Result<Frame<Bytes>, Infallible>>>,
> {
    let (sender, connection) =
        conn::http1::handshake(TokioIo::new(TcpStream::connect(proxy).await.unwrap()))
            .await
            .unwrap();
    tokio::task::spawn_local(connection);
    sender
}

#[tokio::test]
async fn an_upload_reaches_the_upstream_before_the_client_finishes_sending() -> TestResult {
    LocalSet::new()
        .run_until(async {
            // Answers as soon as the first body frame arrives and keeps draining the rest.
            let upstream = upstream(false, |request: Request<Incoming>| async move {
                let mut body = request.into_body();
                let first = body
                    .frame()
                    .await
                    .and_then(Result::ok)
                    .and_then(|frame| frame.into_data().ok());
                tokio::task::spawn_local(async move { while body.frame().await.is_some() {} });
                let size = first.map_or(0, |data| data.len());
                Response::new(frames(vec![Frame::data(Bytes::from(size.to_string()))]))
            })
            .await;
            let (proxy, stop) = gateway(upstream, "http").await;
            let (chunks, receiver) = mpsc::channel::<Bytes>(1);
            let body = StreamBody::new(
                tokio_stream_from(receiver)
                    .map(|chunk| Ok(Frame::data(chunk)))
                    .boxed_local(),
            );
            let mut client = http1(proxy).await;
            let response = client.send_request(
                Request::post("/s/upload")
                    .header("host", "gateway")
                    .header("content-length", (64 * 1024 * 1024).to_string())
                    .body(body)?,
            );
            // Only the first megabyte is ever sent.
            chunks.send(pattern(0, 1024 * 1024)).await?;
            let response = timeout(Duration::from_secs(5), response).await??;
            assert_eq!(response.status(), StatusCode::OK);
            let _ = stop.send(());
            Ok(())
        })
        .await
}

#[tokio::test]
async fn large_bodies_arrive_byte_for_byte_in_both_directions() -> TestResult {
    LocalSet::new()
        .run_until(async {
            const UPLOAD_CHUNKS: usize = 16;
            const DOWNLOAD_CHUNKS: usize = 32;
            const CHUNK: usize = 1024 * 1024;
            // Checksums the upload, then streams back 32 MB.
            let upstream = upstream(false, |request: Request<Incoming>| async move {
                let mut body = request.into_body();
                let (mut sum, mut length) = (0, 0);
                while let Some(Ok(frame)) = body.frame().await {
                    if let Ok(data) = frame.into_data() {
                        sum = checksum(sum, &data);
                        length += data.len();
                    }
                }
                let mut headers = HeaderMap::new();
                headers.insert("x-upload-sum", HeaderValue::from(sum));
                headers.insert("x-upload-length", HeaderValue::from(length));
                let mut response = Response::new(StreamBody::new(
                    stream::iter(
                        (0..DOWNLOAD_CHUNKS).map(|index| Ok(Frame::data(pattern(index, CHUNK)))),
                    )
                    .boxed_local(),
                ));
                *response.headers_mut() = headers;
                response
            })
            .await;
            let (proxy, stop) = gateway(upstream, "http").await;
            let expected_upload =
                (0..UPLOAD_CHUNKS).fold(0, |sum, index| checksum(sum, &pattern(index, CHUNK)));
            let expected_download =
                (0..DOWNLOAD_CHUNKS).fold(0, |sum, index| checksum(sum, &pattern(index, CHUNK)));

            let mut client = http1(proxy).await;
            let upload = StreamBody::new(
                stream::iter(
                    (0..UPLOAD_CHUNKS).map(|index| Ok(Frame::data(pattern(index, CHUNK)))),
                )
                .boxed_local(),
            );
            let response = client
                .send_request(
                    Request::post("/s/echo")
                        .header("host", "gateway")
                        .header("content-length", (UPLOAD_CHUNKS * CHUNK).to_string())
                        .body(upload)?,
                )
                .await?;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.headers()["x-upload-length"],
                (UPLOAD_CHUNKS * CHUNK).to_string()
            );
            assert_eq!(
                response.headers()["x-upload-sum"],
                expected_upload.to_string()
            );

            // A slow reader: pauses between frames while the upstream keeps sending.
            let mut body = response.into_body();
            let (mut sum, mut length, mut frames_read) = (0, 0, 0);
            while let Some(frame) = body.frame().await {
                if let Ok(data) = frame?.into_data() {
                    sum = checksum(sum, &data);
                    length += data.len();
                    frames_read += 1;
                    if frames_read % 64 == 0 {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                }
            }
            assert_eq!(length, DOWNLOAD_CHUNKS * CHUNK);
            assert_eq!(sum, expected_download);
            let _ = stop.send(());
            Ok(())
        })
        .await
}

#[tokio::test]
async fn grpc_status_trailers_reach_an_h2_client() -> TestResult {
    LocalSet::new()
        .run_until(async {
            let upstream = upstream(true, |_request: Request<Incoming>| async move {
                let mut trailers = HeaderMap::new();
                trailers.insert("grpc-status", HeaderValue::from_static("0"));
                let mut response = Response::new(frames(vec![
                    Frame::data(Bytes::from_static(b"\0\0\0\0\x02hi")),
                    Frame::trailers(trailers),
                ]));
                response
                    .headers_mut()
                    .insert("content-type", HeaderValue::from_static("application/grpc"));
                response
            })
            .await;
            let (proxy, stop) = gateway(upstream, "grpc").await;
            let (mut client, connection) = conn::http2::handshake(
                TokioExecutor::new(),
                TokioIo::new(TcpStream::connect(proxy).await?),
            )
            .await?;
            tokio::task::spawn_local(connection);
            let response = client
                .send_request(
                    Request::post(format!("http://{proxy}/s/pkg.Service/Call"))
                        .header("content-type", "application/grpc")
                        .header("te", "trailers")
                        .body(Full::new(Bytes::from_static(b"\0\0\0\0\0")))?,
                )
                .await?;
            assert_eq!(response.status(), StatusCode::OK);
            let collected = response.into_body().collect().await?;
            assert_eq!(
                collected.trailers().map(|t| t["grpc-status"].clone()),
                Some(HeaderValue::from_static("0"))
            );
            let _ = stop.send(());
            Ok(())
        })
        .await
}

#[tokio::test]
async fn a_departing_client_closes_the_upstream_exchange() -> TestResult {
    LocalSet::new()
        .run_until(async {
            let open = Rc::new(Cell::new(0_i32));
            let tracked = Rc::clone(&open);
            // Streams an endless body; counts upstream exchanges still being served.
            let upstream = upstream(false, move |_request: Request<Incoming>| {
                let tracked = Rc::clone(&tracked);
                async move {
                    tracked.set(tracked.get() + 1);
                    let guard = Guard(tracked);
                    let endless = stream::unfold((0, guard), |(index, guard)| async move {
                        tokio::time::sleep(Duration::from_millis(2)).await;
                        Some((
                            Ok(Frame::data(pattern(index, 16 * 1024))),
                            (index + 1, guard),
                        ))
                    });
                    Response::new(StreamBody::new(endless.boxed_local()))
                }
            })
            .await;
            let (proxy, stop) = gateway(upstream, "http").await;
            {
                let mut client = http1(proxy).await;
                let response = client
                    .send_request(
                        Request::get("/s/stream")
                            .header("host", "gateway")
                            .body(frames(vec![]))?,
                    )
                    .await?;
                let mut body = response.into_body();
                body.frame().await;
                assert_eq!(open.get(), 1);
            }
            // The client connection is gone; the gateway drops the upstream body.
            timeout(Duration::from_secs(2), async {
                while open.get() != 0 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .map_err(|_| "the upstream kept streaming after the client left")?;
            let _ = stop.send(());
            Ok(())
        })
        .await
}

/// Decrements the shared count when the upstream body is dropped.
struct Guard(Rc<Cell<i32>>);

impl Drop for Guard {
    fn drop(&mut self) {
        self.0.set(self.0.get() - 1);
    }
}

fn tokio_stream_from(
    mut receiver: mpsc::Receiver<Bytes>,
) -> impl futures_util::Stream<Item = Bytes> {
    stream::poll_fn(move |cx| receiver.poll_recv(cx))
}

#[derive(Clone, Copy)]
struct LocalExec;

impl<F: Future + 'static> hyper::rt::Executor<F> for LocalExec {
    fn execute(&self, future: F) {
        tokio::task::spawn_local(future);
    }
}
