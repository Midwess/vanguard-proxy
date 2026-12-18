//! Bounded HTTP and gRPC readiness checks through the normal upstream connection setup.

use super::{
    dns::AddressBook,
    forward::{self, ConnectLimits, ForwardError},
    pool::{Hello, Pool},
    preamble::HelloRefusal,
    reserved_path::is_reserved,
    timeouts::timed_out,
    tls::UpstreamTls,
};
use crate::{
    body::RequestBody,
    hello::{HelloTarget, SigningKey},
    routing::{Destination, Dial, Scheme},
};
use futures_util::{StreamExt, stream};
use http_body_util::{BodyExt, Limited};
use hyper::{
    Method, Request, Response, StatusCode, Uri, Version,
    body::{Bytes, Incoming},
    header::{CONTENT_TYPE, HOST, TE},
};
use std::{cell::RefCell, io, net::SocketAddr, pin::pin, time::Duration};
use tokio::time::{Instant, timeout_at};

const PROBE_TIMEOUT: Duration = Duration::from_secs(2);
const CONCURRENT_ADDRESSES: usize = 4;
const MAX_GRPC_REPLY_BYTES: usize = 1024;
const GRPC_HEALTH_PATH: &str = "/grpc.health.v1.Health/Check";

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ProbeResult {
    /// Every address that was checked for this replica. Keeping failed addresses here
    /// lets workers exclude the whole replica when no address is ready.
    pub checked: Vec<SocketAddr>,
    pub ready: Vec<SocketAddr>,
    pub address: Option<SocketAddr>,
    pub reason: Option<&'static str>,
}

impl ProbeResult {
    fn failed(reason: &'static str) -> Self {
        Self {
            checked: Vec::new(),
            ready: Vec::new(),
            address: None,
            reason: Some(reason),
        }
    }

    fn failed_for(reason: &'static str, destination: &Destination, book: &AddressBook) -> Self {
        Self {
            checked: addresses(destination, book),
            ..Self::failed(reason)
        }
    }
}

/// Checks the currently resolved addresses of one replica within one deadline.
pub(crate) async fn check(
    destination: &Destination,
    path: &str,
    signed_service: &str,
    replica_id: &str,
    key: &SigningKey,
    book: &AddressBook,
    tls: &UpstreamTls,
) -> ProbeResult {
    let grpc = matches!(destination.scheme, Scheme::Grpc | Scheme::Grpcs);
    if !path.starts_with('/') || path.contains(['?', '#']) || (grpc && path != GRPC_HEALTH_PATH) {
        return ProbeResult::failed_for("invalid_target", destination, book);
    }
    let target = format!("{}{path}", destination.base_path);
    if is_reserved(&target, &destination.base_path) {
        return ProbeResult::failed_for("invalid_target", destination, book);
    }
    let addresses = addresses(destination, book);
    let Some(&first_address) = addresses.first() else {
        return ProbeResult::failed("dns_unresolved");
    };

    let hello = Hello {
        key,
        target: HelloTarget {
            service: signed_service,
            replica: replica_id,
        },
    };
    let deadline = Instant::now() + PROBE_TIMEOUT;
    let checked = addresses.clone();
    let mut checks = pin!(
        stream::iter(addresses.into_iter().map(|address| {
            let target = target.as_str();
            async move {
                (
                    address,
                    check_address(destination, address, target, grpc, hello, tls).await,
                )
            }
        }))
        .buffer_unordered(CONCURRENT_ADDRESSES)
    );
    let mut ready = Vec::new();
    let mut failed = None;
    loop {
        match timeout_at(deadline, checks.next()).await {
            Ok(Some((address, Ok(())))) => ready.push(address),
            Ok(Some((address, Err(reason)))) => {
                failed.get_or_insert((address, reason));
            }
            Ok(None) | Err(_) => break,
        }
    }

    ready.sort_unstable();
    let (address, reason) = match (ready.first(), failed) {
        (Some(&address), _) => (Some(address), None),
        (_, Some((address, reason))) => (Some(address), Some(reason)),
        _ => (Some(first_address), Some("timeout")),
    };
    ProbeResult {
        checked,
        ready,
        address,
        reason,
    }
}

/// Resolves the addresses a destination currently exposes to the worker.
pub(crate) fn addresses(destination: &Destination, book: &AddressBook) -> Vec<SocketAddr> {
    match &destination.dial {
        Dial::Address(address) => vec![*address],
        Dial::Name { host, port } => book
            .addresses(host)
            .iter()
            .map(|ip| SocketAddr::new(*ip, *port))
            .collect(),
    }
}

async fn check_address(
    destination: &Destination,
    address: SocketAddr,
    path: &str,
    grpc: bool,
    hello: Hello<'_>,
    tls: &UpstreamTls,
) -> Result<(), &'static str> {
    let request = request(destination, path, grpc)?;
    // Use a fresh connection and close it after the probe. The request pool and passive
    // health observations belong to the forwarding worker.
    let pool = RefCell::new(Pool::default());
    let connection = forward::acquire(
        &pool,
        tls,
        destination,
        address,
        ConnectLimits {
            connect: PROBE_TIMEOUT,
            write: PROBE_TIMEOUT,
        },
        hello,
    )
    .await
    .map_err(|error| match HelloRefusal::of(&error) {
        Some(_) => "hello_refused",
        None if error.kind() == io::ErrorKind::TimedOut => "timeout",
        None => ForwardError::Connect(error).category(),
    })?;
    let answer = connection.answer();
    let response = connection.send(&pool, request).await.map_err(|error| {
        if answer.refusal().is_some() {
            "hello_refused"
        } else if timed_out(&error) {
            "timeout"
        } else {
            ForwardError::Upstream(error).category()
        }
    })?;
    if !response.status().is_success() {
        return Err("readiness_http_status");
    }
    if grpc {
        return grpc_ready(response).await;
    }
    Ok(())
}

fn request(
    destination: &Destination,
    path: &str,
    grpc: bool,
) -> Result<Request<RequestBody>, &'static str> {
    if grpc {
        let uri = Uri::builder()
            .scheme("http")
            .authority(destination.authority.clone())
            .path_and_query(path)
            .build()
            .map_err(|_| "invalid_target")?;
        return Request::builder()
            .method(Method::POST)
            .version(Version::HTTP_2)
            .uri(uri)
            .header(CONTENT_TYPE, "application/grpc")
            .header(TE, "trailers")
            .body(RequestBody::from(Bytes::from_static(&[0; 5])))
            .map_err(|_| "invalid_target");
    }
    Request::builder()
        .method(Method::GET)
        .version(Version::HTTP_11)
        .uri(path)
        .header(HOST, destination.authority.as_str())
        .body(RequestBody::Empty)
        .map_err(|_| "invalid_target")
}

async fn grpc_ready(response: Response<Incoming>) -> Result<(), &'static str> {
    if response.status() != StatusCode::OK
        || !response.headers().get(CONTENT_TYPE).is_some_and(|value| {
            let value = value.as_bytes();
            matches!(
                value.strip_prefix(b"application/grpc"),
                Some([] | [b'+' | b';', ..])
            )
        })
    {
        return Err("readiness_grpc_response");
    }
    let response = Limited::new(response.into_body(), MAX_GRPC_REPLY_BYTES)
        .collect()
        .await
        .map_err(|_| "readiness_grpc_response")?;
    if response
        .trailers()
        .and_then(|headers| headers.get("grpc-status"))
        .map(|value| value.as_bytes())
        != Some(b"0")
    {
        return Err("readiness_grpc_status");
    }
    // HealthCheckResponse contains one enum field. A standard unary reply carries a
    // single uncompressed message with field 1 set, or omits the default UNKNOWN (0).
    match response.to_bytes().as_ref() {
        [0, 0, 0, 0, 2, 8, 1] => Ok(()),
        [0, 0, 0, 0, 2, 8, 0 | 2 | 3] | [0, 0, 0, 0, 0] => Err("readiness_not_serving"),
        _ => Err("readiness_grpc_response"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hello::testing::read_hello;
    use http_body_util::Full;
    use hyper::{HeaderMap, header::HeaderValue, server::conn, service::service_fn};
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use std::{convert::Infallible, future::ready};
    use tokio::{net::TcpListener, task::LocalSet};

    const SERVICE: &str = "orders@1.0.0";
    const REPLICA: &str = "orders-1";

    #[tokio::test]
    async fn a_refused_connection_reports_its_address_without_marking_it_ready() {
        LocalSet::new()
            .run_until(async {
                let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let address = socket.local_addr().unwrap();
                drop(socket);
                let key = SigningKey::from_row(&crate::fixtures::signing_key_row()).unwrap();
                let destination = Destination::parse(&format!("http://{address}"), None).unwrap();
                let result = check(
                    &destination,
                    "/ready",
                    SERVICE,
                    REPLICA,
                    &key,
                    &AddressBook::default(),
                    &UpstreamTls::default(),
                )
                .await;
                assert!(result.ready.is_empty());
                assert_eq!(result.address, Some(address));
                assert_eq!(result.reason, Some("connect_refused"));
            })
            .await;
    }

    #[tokio::test]
    async fn http_checks_the_registered_path_after_a_signed_hello() {
        LocalSet::new()
            .run_until(async {
                let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let address = socket.local_addr().unwrap();
                let serving = tokio::task::spawn_local(async move {
                    let (mut stream, _) = socket.accept().await.unwrap();
                    let hello = read_hello(&mut stream).await;
                    assert!(hello.fixture_signed);
                    assert_eq!(hello.service, SERVICE);
                    assert_eq!(hello.replica, REPLICA);
                    let service = service_fn(move |request: Request<Incoming>| async move {
                        assert_eq!(request.method(), Method::GET);
                        assert_eq!(request.uri().path(), "/app/ready");
                        assert_eq!(request.headers()[HOST], address.to_string());
                        Ok::<_, Infallible>(Response::new(Full::new(Bytes::from_static(b"ok"))))
                    });
                    let _ = conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
                let key = SigningKey::from_row(&crate::fixtures::signing_key_row()).unwrap();
                let destination =
                    Destination::parse(&format!("http://{address}/app"), None).unwrap();
                let result = check(
                    &destination,
                    "/ready",
                    SERVICE,
                    REPLICA,
                    &key,
                    &AddressBook::default(),
                    &UpstreamTls::default(),
                )
                .await;
                assert_eq!(result.ready, [address], "{result:?}");
                assert_eq!(result.reason, None);
                serving.await.unwrap();
            })
            .await;
    }

    #[tokio::test]
    async fn grpc_requires_serving_even_when_http_and_grpc_statuses_are_ok() {
        LocalSet::new()
            .run_until(async {
                for (health, expected) in [(1, None), (2, Some("readiness_not_serving"))] {
                    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let address = socket.local_addr().unwrap();
                    let serving = tokio::task::spawn_local(async move {
                        let (mut stream, _) = socket.accept().await.unwrap();
                        let hello = read_hello(&mut stream).await;
                        assert!(hello.fixture_signed);
                        assert_eq!(hello.replica, REPLICA);
                        let service = service_fn(move |request: Request<Incoming>| async move {
                            assert_eq!(request.method(), Method::POST);
                            assert_eq!(request.uri().path(), GRPC_HEALTH_PATH);
                            let body = request.into_body().collect().await.unwrap().to_bytes();
                            assert_eq!(body.as_ref(), [0; 5]);
                            let mut trailers = HeaderMap::new();
                            trailers.insert("grpc-status", HeaderValue::from_static("0"));
                            let response =
                                Full::new(Bytes::copy_from_slice(&[0, 0, 0, 0, 2, 8, health]))
                                    .with_trailers(ready(Some(Ok(trailers))));
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .header(CONTENT_TYPE, "application/grpc")
                                    .body(response)
                                    .unwrap(),
                            )
                        });
                        let _ = conn::http2::Builder::new(TokioExecutor::new())
                            .serve_connection(TokioIo::new(stream), service)
                            .await;
                    });
                    let key = SigningKey::from_row(&crate::fixtures::signing_key_row()).unwrap();
                    let destination =
                        Destination::parse(&format!("grpc://{address}"), None).unwrap();
                    let result = check(
                        &destination,
                        GRPC_HEALTH_PATH,
                        SERVICE,
                        REPLICA,
                        &key,
                        &AddressBook::default(),
                        &UpstreamTls::default(),
                    )
                    .await;
                    assert_eq!(result.reason, expected);
                    assert_eq!(result.ready.first(), expected.is_none().then_some(&address));
                    serving.await.unwrap();
                }
            })
            .await;
    }
}
