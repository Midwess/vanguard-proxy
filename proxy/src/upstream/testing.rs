//! A local upstream for tests: answers every request with JSON describing what it received.

use http_body_util::{BodyExt, Full};
use hyper::{Request, Response, body::Bytes, server::conn, service::service_fn};
use hyper_util::rt::TokioIo;
use std::{cell::Cell, convert::Infallible, net::SocketAddr, rc::Rc, time::Duration};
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
}

pub struct TestUpstream {
    pub addr: SocketAddr,
    pub observed: Rc<Observed>,
}

impl TestUpstream {
    /// Serves on the current `LocalSet` until the test's runtime ends. `delay` holds each
    /// response head back to keep requests in flight.
    pub async fn start(speaks: Speaks, delay: Duration) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let observed = Rc::new(Observed::default());
        let counts = Rc::clone(&observed);
        tokio::task::spawn_local(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                counts.accepted.set(counts.accepted.get() + 1);
                counts.open.set(counts.open.get() + 1);
                let counts = Rc::clone(&counts);
                tokio::task::spawn_local(async move {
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

async fn describe(request: Request<hyper::body::Incoming>) -> Response<Full<Bytes>> {
    let (head, body) = request.into_parts();
    let body = body
        .collect()
        .await
        .map(|b| b.to_bytes())
        .unwrap_or_default();
    let headers: serde_json::Map<String, serde_json::Value> = head
        .headers
        .iter()
        .map(|(name, value)| {
            (
                name.as_str().to_owned(),
                value.to_str().unwrap_or("<binary>").into(),
            )
        })
        .collect();
    let description = serde_json::json!({
        "method": head.method.as_str(),
        "uri": head.uri.to_string(),
        "version": format!("{:?}", head.version),
        "headers": headers,
        "body_bytes": body.len(),
    });
    Response::new(Full::new(Bytes::from(description.to_string())))
}

#[derive(Clone, Copy)]
struct LocalExec;

impl<F: Future + 'static> hyper::rt::Executor<F> for LocalExec {
    fn execute(&self, future: F) {
        tokio::task::spawn_local(future);
    }
}
