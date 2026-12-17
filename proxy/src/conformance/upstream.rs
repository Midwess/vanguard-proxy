//! The conformance upstream: one port speaking HTTP/1.1 (with upgrades) and h2c, with one
//! endpoint per protocol behavior the gateway must carry. It records what it saw, and
//! counts streams that end because the peer went away.

use futures_util::{SinkExt, StreamExt};
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::{
    HeaderMap, Request, Response, StatusCode,
    body::{Body, Bytes, Frame, Incoming, SizeHint},
    header::{CONNECTION, CONTENT_TYPE, HeaderValue, UPGRADE},
    service::service_fn,
};
use hyper_util::{rt::TokioIo, server::conn::auto};
use serde_json::{Map, Value, json};
use std::{
    cell::{Cell, RefCell},
    convert::Infallible,
    io,
    net::SocketAddr,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::net::TcpListener;
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{handshake::derive_accept_key, protocol::Role},
};

/// Bodies may hold `Rc` state: everything runs on the test's `LocalSet`.
pub type UpstreamBody = Pin<Box<dyn Body<Data = Bytes, Error = io::Error>>>;

/// What the upstream saw.
#[derive(Default)]
pub struct Observed {
    pub requests: Cell<usize>,
    /// Streams the upstream was still producing when the peer went away.
    pub cancelled: Cell<usize>,
    pub websocket_sessions: Cell<usize>,
}

pub struct ConformanceUpstream {
    pub addr: SocketAddr,
    pub observed: Rc<Observed>,
}

impl ConformanceUpstream {
    /// Serves on the current `LocalSet` until the test's runtime ends.
    pub async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let observed = Rc::new(Observed::default());
        let shared = Rc::clone(&observed);
        tokio::task::spawn_local(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                let observed = Rc::clone(&shared);
                tokio::task::spawn_local(async move {
                    crate::hello::testing::read_hello(&mut stream).await;
                    let service = service_fn(move |request| {
                        let observed = Rc::clone(&observed);
                        async move { Ok::<_, Infallible>(route(request, observed).await) }
                    });
                    let _ = auto::Builder::new(LocalExec)
                        .serve_connection_with_upgrades(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        Self { addr, observed }
    }
}

#[derive(Clone, Copy)]
struct LocalExec;

impl<F: Future + 'static> hyper::rt::Executor<F> for LocalExec {
    fn execute(&self, future: F) {
        tokio::task::spawn_local(future);
    }
}

async fn route(request: Request<Incoming>, observed: Rc<Observed>) -> Response<UpstreamBody> {
    observed.requests.set(observed.requests.get() + 1);
    let path = request.uri().path().to_owned();
    if let Some(method) = path.strip_prefix("/conformance.Echo/") {
        return grpc(method, request, observed).await;
    }
    match path.as_str() {
        "/echo" => echo(request),
        "/chunked" => chunked(),
        "/sse" => sse(request, observed),
        "/slow" => slow(observed),
        "/ws" => websocket(request, observed),
        "/internal" => internal(),
        // Switches protocols although nothing asked it to.
        "/unasked-101" => {
            let mut response = Response::new(empty());
            *response.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
            response
                .headers_mut()
                .insert(UPGRADE, HeaderValue::from_static("websocket"));
            response
        }
        status if status.starts_with("/status/") => {
            status_response(status.trim_start_matches("/status/"))
        }
        _ => describe(request).await,
    }
}

fn boxed<B>(body: B) -> UpstreamBody
where
    B: Body<Data = Bytes, Error = io::Error> + 'static,
{
    Box::pin(body)
}

fn full(bytes: impl Into<Bytes>) -> UpstreamBody {
    boxed(Full::new(bytes.into()).map_err(|never| match never {}))
}

fn empty() -> UpstreamBody {
    full(Bytes::new())
}

/// The request as JSON: method, URI, version, every header with all its values, the
/// body's length, and its trailers.
async fn describe(request: Request<Incoming>) -> Response<UpstreamBody> {
    let (head, body) = request.into_parts();
    let collected = body.collect().await;
    let (bytes, trailers) = match collected {
        Ok(collected) => {
            let trailers = collected.trailers().cloned();
            (collected.to_bytes(), trailers)
        }
        Err(_) => (Bytes::new(), None),
    };
    let json = json!({
        "method": head.method.as_str(),
        "uri": head.uri.to_string(),
        "version": format!("{:?}", head.version),
        "headers": header_object(&head.headers),
        "body_bytes": bytes.len(),
        "body_sha": checksum(&bytes),
        "trailers": trailers.as_ref().map(header_object),
    });
    let mut response = Response::new(full(json.to_string()));
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response
}

pub fn header_object(headers: &HeaderMap) -> Value {
    let mut object = Map::new();
    for name in headers.keys() {
        let values: Vec<Value> = headers
            .get_all(name)
            .iter()
            .map(|value| Value::String(String::from_utf8_lossy(value.as_bytes()).into_owned()))
            .collect();
        object.insert(name.as_str().to_owned(), Value::Array(values));
    }
    Value::Object(object)
}

/// A cheap order-sensitive checksum, so tests can compare large bodies byte for byte.
pub fn checksum(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325u64, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

/// Streams the request body back frame by frame, trailers included, while it arrives.
fn echo(request: Request<Incoming>) -> Response<UpstreamBody> {
    let content_type = request.headers().get(CONTENT_TYPE).cloned();
    let body = request.into_body().map_err(io::Error::other);
    let mut response = Response::new(boxed(body));
    if let Some(content_type) = content_type {
        response.headers_mut().insert(CONTENT_TYPE, content_type);
    }
    response
}

/// A body of unknown length in three paced chunks, then trailers.
fn chunked() -> Response<UpstreamBody> {
    let frames = futures_util::stream::iter(["first ", "second ", "third"])
        .then(|chunk| async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            Ok::<_, io::Error>(Frame::data(Bytes::from_static(chunk.as_bytes())))
        })
        .chain(futures_util::stream::once(async {
            let mut trailers = HeaderMap::new();
            trailers.insert("x-trailer", HeaderValue::from_static("end"));
            trailers.insert("x-internal-trace", HeaderValue::from_static("private"));
            trailers.insert("x-internal", HeaderValue::from_static("bare"));
            Ok(Frame::trailers(trailers))
        }));
    let mut response = Response::new(boxed(StreamBody::new(frames)));
    // HTTP/1.1 sends only the trailer fields the head declares.
    let headers = response.headers_mut();
    headers.append(
        "trailer",
        HeaderValue::from_static("X-Internal-Trace, x-trailer"),
    );
    headers.append("trailer", HeaderValue::from_static("X-Internal"));
    response
}

/// An answer that hands the gateway internal headers next to ordinary ones and cookies.
fn internal() -> Response<UpstreamBody> {
    let mut response = Response::new(full("internal"));
    let headers = response.headers_mut();
    for (name, value) in [
        ("x-internal-user", "u-42"),
        ("x-internal-debug", "trace-7"),
        ("x-internal", "bare"),
        ("set-cookie", "a=1"),
        ("set-cookie", "b=2"),
        ("x-public", "kept"),
    ] {
        headers.append(name, HeaderValue::from_static(value));
    }
    response
}

fn status_response(code: &str) -> Response<UpstreamBody> {
    let status = code
        .parse::<u16>()
        .ok()
        .and_then(|code| StatusCode::from_u16(code).ok())
        .unwrap_or(StatusCode::BAD_REQUEST);
    let body = if matches!(status.as_u16(), 204 | 304) {
        empty()
    } else {
        full(format!("status {}", status.as_u16()))
    };
    let mut response = Response::new(body);
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert("x-status", HeaderValue::from(status.as_u16()));
    response
}

/// Counts a stream as cancelled when it is dropped before it finished.
struct CancelGuard {
    observed: Rc<Observed>,
    finished: bool,
}

impl Drop for CancelGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.observed
                .cancelled
                .set(self.observed.cancelled.get() + 1);
        }
    }
}

/// Server-sent events: `events` events, `gap_ms` apart; the first echoes `Last-Event-ID`.
fn sse(request: Request<Incoming>, observed: Rc<Observed>) -> Response<UpstreamBody> {
    let query = request.uri().query().unwrap_or_default().to_owned();
    let parameter = |name: &str| {
        query
            .split('&')
            .find_map(|pair| pair.strip_prefix(&format!("{name}=")))
            .and_then(|value| value.parse::<u64>().ok())
    };
    let events = parameter("events").unwrap_or(3);
    let gap = Duration::from_millis(parameter("gap_ms").unwrap_or(50));
    let resumed = request
        .headers()
        .get("last-event-id")
        .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned());
    let guard = Rc::new(RefCell::new(CancelGuard {
        observed,
        finished: false,
    }));
    let frames = futures_util::stream::iter(0..events).then(move |index| {
        let resumed = resumed.clone();
        let guard = Rc::clone(&guard);
        async move {
            if index > 0 {
                tokio::time::sleep(gap).await;
            }
            if index + 1 == events {
                guard.borrow_mut().finished = true;
            }
            let data = match (index, resumed) {
                (0, Some(last)) => format!("resumed after {last}"),
                _ => format!("event {index}"),
            };
            Ok::<_, io::Error>(Frame::data(Bytes::from(format!(
                "id: {index}\nevent: tick\ndata: {data}\n\n"
            ))))
        }
    });
    let mut response = Response::new(boxed(StreamBody::new(frames)));
    let headers = response.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("text/event-stream"));
    headers.insert("cache-control", HeaderValue::from_static("no-cache"));
    response
}

/// A body that never ends: a chunk every 20 ms until the peer goes away.
fn slow(observed: Rc<Observed>) -> Response<UpstreamBody> {
    let guard = Rc::new(CancelGuard {
        observed,
        finished: false,
    });
    let frames = futures_util::stream::unfold(guard, |guard| async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        Some((
            Ok::<_, io::Error>(Frame::data(Bytes::from_static(b"tick\n"))),
            guard,
        ))
    });
    Response::new(boxed(StreamBody::new(frames)))
}

/// A WebSocket echo. `x-ws-reject` refuses the upgrade; the first offered subprotocol is
/// accepted.
fn websocket(mut request: Request<Incoming>, observed: Rc<Observed>) -> Response<UpstreamBody> {
    let headers = request.headers();
    let upgrade = headers
        .get(UPGRADE)
        .is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"websocket"));
    let key = headers.get("sec-websocket-key").cloned();
    if !upgrade || key.is_none() || headers.contains_key("x-ws-reject") {
        let mut response = Response::new(full("websocket refused"));
        *response.status_mut() = StatusCode::FORBIDDEN;
        return response;
    }
    let protocol = headers
        .get("sec-websocket-protocol")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(',').next())
        .map(|value| value.trim().to_owned());
    let accept = derive_accept_key(key.unwrap().as_bytes());
    let on_upgrade = hyper::upgrade::on(&mut request);
    tokio::task::spawn_local(async move {
        let Ok(upgraded) = on_upgrade.await else {
            return;
        };
        observed
            .websocket_sessions
            .set(observed.websocket_sessions.get() + 1);
        let mut socket =
            WebSocketStream::from_raw_socket(TokioIo::new(upgraded), Role::Server, None).await;
        // A received Close is answered by the next read, which then ends the stream.
        while let Some(Ok(message)) = socket.next().await {
            if (message.is_text() || message.is_binary()) && socket.send(message).await.is_err() {
                break;
            }
        }
    });
    let mut response = Response::new(empty());
    *response.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
    let headers = response.headers_mut();
    headers.insert(UPGRADE, HeaderValue::from_static("websocket"));
    headers.insert(CONNECTION, HeaderValue::from_static("upgrade"));
    headers.insert("x-internal-session", HeaderValue::from_static("s-1"));
    headers.insert(
        "sec-websocket-accept",
        HeaderValue::from_str(&accept).unwrap(),
    );
    if let Some(protocol) = protocol {
        headers.insert(
            "sec-websocket-protocol",
            HeaderValue::from_str(&protocol).unwrap(),
        );
    }
    response
}

/// gRPC length-prefixed messages (uncompressed).
pub fn grpc_frame(message: &[u8]) -> Bytes {
    let mut frame = Vec::with_capacity(5 + message.len());
    frame.push(0);
    frame.extend_from_slice(&(message.len() as u32).to_be_bytes());
    frame.extend_from_slice(message);
    Bytes::from(frame)
}

/// Splits complete gRPC messages off the front of `buffer`.
pub fn grpc_messages(buffer: &mut Vec<u8>) -> Vec<Vec<u8>> {
    let mut messages = Vec::new();
    while buffer.len() >= 5 {
        let length = u32::from_be_bytes(buffer[1..5].try_into().unwrap()) as usize;
        if buffer.len() < 5 + length {
            break;
        }
        messages.push(buffer[5..5 + length].to_vec());
        buffer.drain(..5 + length);
    }
    messages
}

fn grpc_trailers(status: u32, request: &HeaderMap) -> HeaderMap {
    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", HeaderValue::from(status));
    // For the gateway only; never reaches a client.
    trailers.insert("x-internal-trace", HeaderValue::from_static("t-1"));
    if let Some(meta) = request.get("x-meta") {
        trailers.insert("x-echo-meta", meta.clone());
    }
    if let Some(meta) = request.get("x-meta-bin") {
        trailers.insert("x-echo-meta-bin", meta.clone());
    }
    trailers
}

fn grpc_response(body: UpstreamBody) -> Response<UpstreamBody> {
    let mut response = Response::new(body);
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/grpc"));
    response
}

/// Messages, then trailers.
fn grpc_body(messages: Vec<Vec<u8>>, trailers: HeaderMap) -> UpstreamBody {
    let frames = messages
        .into_iter()
        .map(|message| Ok::<_, io::Error>(Frame::data(grpc_frame(&message))))
        .chain(std::iter::once(Ok(Frame::trailers(trailers))));
    boxed(StreamBody::new(futures_util::stream::iter(frames)))
}

async fn grpc(
    method: &str,
    request: Request<Incoming>,
    observed: Rc<Observed>,
) -> Response<UpstreamBody> {
    let (head, body) = request.into_parts();
    let trailers = grpc_trailers(0, &head.headers);
    match method {
        "Unary" | "ClientStream" | "ServerStream" => {
            let mut buffer = body
                .collect()
                .await
                .map(|collected| collected.to_bytes().to_vec())
                .unwrap_or_default();
            let messages = grpc_messages(&mut buffer);
            let reply = match method {
                "Unary" => messages,
                "ClientStream" => {
                    let total: usize = messages.iter().map(Vec::len).sum();
                    vec![format!("{} messages, {total} bytes", messages.len()).into_bytes()]
                }
                _ => {
                    let count = messages
                        .first()
                        .and_then(|message| std::str::from_utf8(message).ok()?.parse().ok())
                        .unwrap_or(0usize);
                    (0..count)
                        .map(|index| format!("item {index}").into_bytes())
                        .collect()
                }
            };
            grpc_response(grpc_body(reply, trailers))
        }
        // The request metadata as one JSON message.
        "Headers" => grpc_response(grpc_body(
            vec![header_object(&head.headers).to_string().into_bytes()],
            trailers,
        )),
        // Each message is echoed as soon as it arrives.
        "Bidi" => grpc_response(boxed(EchoThenTrailers {
            inner: body,
            trailers: Some(trailers),
        })),
        // A trailers-only error: the status travels in the response head, with no body.
        "Fail" => {
            let mut response = grpc_response(empty());
            let headers = response.headers_mut();
            headers.insert("grpc-status", HeaderValue::from_static("3"));
            headers.insert("grpc-message", HeaderValue::from_static("bad%20argument"));
            headers.insert("x-internal-trace", HeaderValue::from_static("t-1"));
            response
        }
        // Never answers; counts the cancellation when the call is abandoned.
        "Hang" => {
            let guard = CancelGuard {
                observed,
                finished: false,
            };
            std::future::pending::<()>().await;
            drop(guard);
            unreachable!()
        }
        _ => {
            let mut response = grpc_response(empty());
            response
                .headers_mut()
                .insert("grpc-status", HeaderValue::from_static("12"));
            response
        }
    }
}

/// Passes each data frame of the request straight back, then ends with `trailers`.
struct EchoThenTrailers {
    inner: Incoming,
    trailers: Option<HeaderMap>,
}

impl Body for EchoThenTrailers {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
        loop {
            if self.trailers.is_none() {
                return Poll::Ready(None);
            }
            match Pin::new(&mut self.inner).poll_frame(cx) {
                Poll::Ready(Some(Ok(frame))) => {
                    if let Ok(data) = frame.into_data() {
                        return Poll::Ready(Some(Ok(Frame::data(data))));
                    }
                }
                Poll::Ready(Some(Err(error))) => {
                    return Poll::Ready(Some(Err(io::Error::other(error))));
                }
                Poll::Ready(None) => {
                    let trailers = self.trailers.take().expect("checked above");
                    return Poll::Ready(Some(Ok(Frame::trailers(trailers))));
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::default()
    }
}
