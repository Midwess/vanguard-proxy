//! A local upstream for tests: answers every request with JSON describing what it received.

use crate::hello::testing::{ReceivedHello, read_hello};
use futures_util::StreamExt;
use http_body_util::{BodyExt, StreamBody};
use hyper::{
    HeaderMap, Request, Response,
    body::{Bytes, Frame},
    header::HeaderValue,
    server::conn,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use std::{
    cell::{Cell, RefCell},
    convert::Infallible,
    net::SocketAddr,
    rc::Rc,
    time::Duration,
};
use tokio::net::TcpListener;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Speaks {
    Http1,
    H2c,
}

/// Counts what the upstream saw; shared with the test through `Rc`.
#[derive(Default)]
pub struct Observed {
    pub accepted: Cell<usize>,
    pub open: Cell<usize>,
    pub requests: Cell<usize>,
    /// Each connection's verified hello, in accept order.
    pub hellos: RefCell<Vec<ReceivedHello>>,
    /// Each connection's TCP peer, in accept order.
    pub peers: RefCell<Vec<SocketAddr>>,
}

pub struct TestUpstream {
    pub addr: SocketAddr,
    pub observed: Rc<Observed>,
}

impl TestUpstream {
    /// Serves on the current `LocalSet` until the test's runtime ends. `delay` holds each
    /// response head back to keep requests in flight.
    pub async fn start(speaks: Speaks, delay: Duration) -> Self {
        Self::serve(speaks, delay, None).await
    }

    /// Like [`TestUpstream::start`], behind TLS with `config`.
    pub async fn start_tls(
        speaks: Speaks,
        delay: Duration,
        config: std::sync::Arc<rustls::ServerConfig>,
    ) -> Self {
        Self::serve(speaks, delay, Some(tokio_rustls::TlsAcceptor::from(config))).await
    }

    async fn serve(
        speaks: Speaks,
        delay: Duration,
        tls: Option<tokio_rustls::TlsAcceptor>,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let observed = Rc::new(Observed::default());
        let counts = Rc::clone(&observed);
        tokio::task::spawn_local(async move {
            loop {
                let Ok((mut stream, peer)) = listener.accept().await else {
                    return;
                };
                counts.accepted.set(counts.accepted.get() + 1);
                counts.open.set(counts.open.get() + 1);
                let counts = Rc::clone(&counts);
                let tls = tls.clone();
                tokio::task::spawn_local(async move {
                    // Every connection Vanguard opens starts with its hello, before TLS.
                    let hello = read_hello(&mut stream).await;
                    counts.hellos.borrow_mut().push(hello);
                    counts.peers.borrow_mut().push(peer);
                    let stream: Box<dyn Stream> = match tls {
                        Some(acceptor) => match acceptor.accept(stream).await {
                            Ok(stream) => Box::new(stream),
                            Err(_) => {
                                counts.open.set(counts.open.get() - 1);
                                return;
                            }
                        },
                        None => Box::new(stream),
                    };
                    let requests = Rc::clone(&counts);
                    let service = service_fn(move |request: Request<hyper::body::Incoming>| {
                        let requests = Rc::clone(&requests);
                        async move {
                            requests.requests.set(requests.requests.get() + 1);
                            tokio::time::sleep(delay).await;
                            Ok::<_, Infallible>(describe(request).await)
                        }
                    });
                    let io = TokioIo::new(stream);
                    let _ = match speaks {
                        Speaks::Http1 => conn::http1::Builder::new()
                            .serve_connection(io, service)
                            .await
                            .map_err(|_| ()),
                        Speaks::H2c => conn::http2::Builder::new(LocalExec)
                            .serve_connection(io, service)
                            .await
                            .map_err(|_| ()),
                    };
                    counts.open.set(counts.open.get() - 1);
                });
            }
        });
        Self { addr, observed }
    }
}

/// A plain or TLS connection to the test upstream.
trait Stream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin {}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin> Stream for T {}

pub type DescribedBody = StreamBody<
    std::pin::Pin<Box<dyn futures_util::Stream<Item = Result<Frame<Bytes>, Infallible>>>>,
>;

/// Answers with a JSON description; a request with `x-want-trailers` also gets
/// `grpc-status: 0` trailers, the way a gRPC server ends a call, and one with
/// `x-want-grpc-status` gets trailers with that status. With `x-stall-ms`, the
/// body's first frame is followed by a pause that long before the final frame. With
/// `x-want-status`, the response has that status, and with `x-want-set-cookie` it sets
/// that cookie. With `x-want-connection-option: <name>`, the response lists `<name>` in
/// `Connection` and carries `<name>: 1`. Each `x-want-response-header: <name>: <value>`
/// line adds that response header, and each `x-want-trailer: <name>: <value>` line adds
/// that field to the trailers a request asks for.
async fn describe(request: Request<hyper::body::Incoming>) -> Response<DescribedBody> {
    let (head, body) = request.into_parts();
    let grpc_status = head.headers.get("x-want-grpc-status").cloned().or_else(|| {
        head.headers
            .contains_key("x-want-trailers")
            .then(|| HeaderValue::from_static("0"))
    });
    let status = head
        .headers
        .get("x-want-status")
        .and_then(|value| hyper::StatusCode::from_bytes(value.as_bytes()).ok())
        .unwrap_or(hyper::StatusCode::OK);
    let stall = head
        .headers
        .get("x-stall-ms")
        .and_then(|value| value.to_str().ok()?.parse().ok())
        .map(Duration::from_millis);
    let body = body
        .collect()
        .await
        .map(|b| b.to_bytes())
        .unwrap_or_default();
    // Repeated headers are reported joined with ", " in `headers`, and line by line, in
    // the order received, in `header_lines`.
    let mut headers = serde_json::Map::new();
    let mut header_lines = serde_json::Map::new();
    for name in head.headers.keys() {
        let values: Vec<&str> = head
            .headers
            .get_all(name)
            .iter()
            .map(|value| value.to_str().unwrap_or("<binary>"))
            .collect();
        headers.insert(name.as_str().to_owned(), values.join(", ").into());
        header_lines.insert(name.as_str().to_owned(), values.into());
    }
    let description = serde_json::json!({
        "method": head.method.as_str(),
        "uri": head.uri.to_string(),
        "version": format!("{:?}", head.version),
        "headers": headers,
        "header_lines": header_lines,
        "body_bytes": body.len(),
    });
    let mut frames = vec![Ok(Frame::data(Bytes::from(description.to_string())))];
    if stall.is_some() {
        frames.push(Ok(Frame::data(Bytes::from_static(b" "))));
    }
    if let Some(status) = grpc_status {
        let mut trailers = HeaderMap::new();
        trailers.insert("grpc-status", status);
        trailers.insert("grpc-message", HeaderValue::from_static("done"));
        append_wanted(&mut trailers, &head.headers, "x-want-trailer");
        frames.push(Ok(Frame::trailers(trailers)));
    }
    let frames = futures_util::stream::iter(frames).then(move |frame| async move {
        // Hold back every frame after the first one when asked to stall.
        if let (Some(pause), Ok(frame)) = (stall, &frame)
            && frame.data_ref().is_some_and(|data| data.as_ref() == b" ")
        {
            tokio::time::sleep(pause).await;
        }
        frame
    });
    let mut response: Response<DescribedBody> = Response::new(StreamBody::new(Box::pin(frames)));
    *response.status_mut() = status;
    if let Some(cookie) = head.headers.get("x-want-set-cookie") {
        response
            .headers_mut()
            .insert(hyper::header::SET_COOKIE, cookie.clone());
    }
    append_wanted(
        response.headers_mut(),
        &head.headers,
        "x-want-response-header",
    );
    if let Some(option) = head
        .headers
        .get("x-want-connection-option")
        .and_then(|name| hyper::header::HeaderName::from_bytes(name.as_bytes()).ok())
    {
        let headers = response.headers_mut();
        headers.insert(
            hyper::header::CONNECTION,
            HeaderValue::from_str(option.as_str()).unwrap(),
        );
        headers.insert(option, HeaderValue::from_static("1"));
    }
    response
}

/// Appends a field for every `<name>: <value>` line of the request's `want` header.
fn append_wanted(fields: &mut HeaderMap, request: &HeaderMap, want: &str) {
    for line in request.get_all(want) {
        let Some((name, value)) = line.to_str().ok().and_then(|line| line.split_once(':')) else {
            continue;
        };
        fields.append(
            hyper::header::HeaderName::from_bytes(name.trim().as_bytes()).unwrap(),
            HeaderValue::from_str(value.trim()).unwrap(),
        );
    }
}

#[derive(Clone, Copy)]
struct LocalExec;

impl<F: Future + 'static> hyper::rt::Executor<F> for LocalExec {
    fn execute(&self, future: F) {
        tokio::task::spawn_local(future);
    }
}

/// A replica that refuses every connection hello the way the SDK does: it reads the
/// hello, writes the refusal (reason: another service version), and closes the connection
/// before reading any HTTP. Counts accepted connections.
pub async fn refusing_hellos() -> (SocketAddr, Rc<Cell<usize>>) {
    refusing_hellos_after(Duration::ZERO).await
}

/// Like [`refusing_hellos`], but each refusal comes `delay` after the hello arrived, so
/// requests can queue on the new connection meanwhile.
pub async fn refusing_hellos_after(delay: Duration) -> (SocketAddr, Rc<Cell<usize>>) {
    use tokio::io::AsyncWriteExt;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = Rc::new(Cell::new(0));
    let counted = Rc::clone(&accepted);
    tokio::task::spawn_local(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            counted.set(counted.get() + 1);
            tokio::task::spawn_local(async move {
                if crate::hello::testing::try_read_hello(&mut stream)
                    .await
                    .is_some()
                {
                    tokio::time::sleep(delay).await;
                    let _ = stream
                        .write_all(&crate::hello::testing::refusal(WRONG_SERVICE))
                        .await;
                    let _ = stream.shutdown().await;
                }
                drop(stream);
            });
        }
    });
    (addr, accepted)
}

/// The SDK's reason code for a hello naming another service version.
pub const WRONG_SERVICE: u8 = 9;

/// A replica that accepts every hello, reads each request whole, and closes the connection
/// without answering, the way an app whose handler failed after acting on the request
/// leaves it. Counts the requests it read.
pub async fn failing_after_reading(speaks: Speaks) -> (SocketAddr, Rc<Cell<usize>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let requests = Rc::new(Cell::new(0));
    let counted = Rc::clone(&requests);
    tokio::task::spawn_local(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let counted = Rc::clone(&counted);
            tokio::task::spawn_local(async move {
                read_hello(&mut stream).await;
                let service = service_fn(move |request: Request<hyper::body::Incoming>| {
                    let counted = Rc::clone(&counted);
                    async move {
                        let _ = request.into_body().collect().await;
                        counted.set(counted.get() + 1);
                        Err::<Response<DescribedBody>, _>(std::io::Error::other("handler failed"))
                    }
                });
                let io = TokioIo::new(stream);
                let _ = match speaks {
                    Speaks::Http1 => conn::http1::Builder::new()
                        .serve_connection(io, service)
                        .await
                        .map_err(|_| ()),
                    Speaks::H2c => conn::http2::Builder::new(LocalExec)
                        .serve_connection(io, service)
                        .await
                        .map_err(|_| ()),
                };
            });
        }
    });
    (addr, requests)
}

/// An HTTP/1.1 replica that answers the first request on each connection with `200` and
/// `body`, then reads the next request and closes without answering it. Counts the
/// requests it read.
pub async fn closing_after_first_answer(body: &'static str) -> (SocketAddr, Rc<Cell<usize>>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let requests = Rc::new(Cell::new(0));
    let counted = Rc::clone(&requests);
    tokio::task::spawn_local(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let counted = Rc::clone(&counted);
            tokio::task::spawn_local(async move {
                read_hello(&mut stream).await;
                // Requests here have no body: the head ends the request.
                let read_head = async |stream: &mut tokio::net::TcpStream| {
                    let mut head = Vec::new();
                    let mut byte = [0; 1];
                    while !head.ends_with(b"\r\n\r\n") {
                        if stream.read(&mut byte).await.unwrap_or(0) == 0 {
                            return false;
                        }
                        head.push(byte[0]);
                    }
                    counted.set(counted.get() + 1);
                    true
                };
                if !read_head(&mut stream).await {
                    return;
                }
                let answer = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(answer.as_bytes()).await;
                read_head(&mut stream).await;
                drop(stream);
            });
        }
    });
    (addr, requests)
}
