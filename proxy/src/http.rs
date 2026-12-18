use crate::{
    pipeline::{RequestPipeline, exchange::Client},
    routing::Listener,
    tunnel::{Tunnel, UpstreamUpgrade},
};
use hyper::{StatusCode, rt::Executor, service::service_fn, upgrade::OnUpgrade};
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    server::conn::auto,
};
use rustls::ServerConfig;
use std::{
    cell::Cell, convert::Infallible, io, net::SocketAddr, pin::pin, rc::Rc, sync::Arc,
    time::Duration,
};
use tokio::{net::TcpListener, sync::watch};
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;
use vanguard_connection::listener::{self, ConnectionBudget};

/// A client that has not finished its TLS handshake by then is disconnected, like one that
/// is slow to send its request head.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy)]
struct LocalExecutor;

impl<F: Future<Output = ()> + 'static> Executor<F> for LocalExecutor {
    fn execute(&self, future: F) {
        tokio::task::spawn_local(future);
    }
}

/// How accepted connections reach Hyper.
pub enum Transport {
    /// HTTP/1.1 and h2c on the cleartext listener.
    Cleartext,
    /// TLS first, with the newest configuration for each new connection.
    Tls(watch::Receiver<Arc<ServerConfig>>),
}

pub async fn serve(
    socket: TcpListener,
    stop: CancellationToken,
    pipeline: Rc<RequestPipeline>,
    budget: Rc<ConnectionBudget>,
    group: Box<str>,
    transport: Transport,
) -> io::Result<()> {
    let builder = Rc::new(builder());
    let shutdown = stop.clone();
    let transport = Rc::new(transport);
    let group: Arc<str> = group.into();

    listener::serve(socket, stop, budget, move |stream, peer| {
        let builder = Rc::clone(&builder);
        let shutdown = shutdown.clone();
        let pipeline = Rc::clone(&pipeline);
        let transport = Rc::clone(&transport);
        let group = Arc::clone(&group);
        async move {
            // Counted from accept until close, TLS handshake included.
            let _open = crate::memory::OpenConnection::open();
            // Small h2 frames and response heads must not wait for delayed ACKs.
            if let Err(error) = stream.set_nodelay(true) {
                log::debug!(event = "proxy.nodelay_failed", error:% = error; "could not disable Nagle's algorithm");
            }
            match &*transport {
                Transport::Cleartext => {
                    let io = TokioIo::new(stream);
                    connection(&builder, io, &pipeline, peer, listener_for(&group, false), shutdown).await;
                }
                Transport::Tls(configs) => {
                    let acceptor = TlsAcceptor::from(Arc::clone(&configs.borrow()));
                    let stream =
                        match tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await
                        {
                            Ok(Ok(stream)) => stream,
                            Ok(Err(error)) => {
                                log::debug!(event = "proxy.tls_handshake_failed", error:% = error; "TLS handshake failed");
                                return;
                            }
                            Err(_) => {
                                log::debug!(event = "proxy.tls_handshake_failed", error = "timed out"; "TLS handshake failed");
                                return;
                            }
                        };
                    let io = TokioIo::new(stream);
                    connection(&builder, io, &pipeline, peer, listener_for(&group, true), shutdown).await;
                }
            }
        }
    })
    .await
}

fn listener_for(group: &str, tls: bool) -> Listener {
    match (group, tls) {
        ("internal", false) => Listener::Proxy,
        ("public", true) => Listener::ProxyTls,
        _ => Listener::Group {
            name: Arc::from(group),
            tls,
        },
    }
}

fn builder() -> auto::Builder<LocalExecutor> {
    let mut builder = auto::Builder::new(LocalExecutor);
    builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(Duration::from_secs(5))
        .max_buf_size(32 * 1024);
    builder
        .http2()
        .max_concurrent_streams(32)
        .max_header_list_size(16 * 1024);
    builder
}

/// Serves one connection's requests through the pipeline until it closes or the gateway
/// stops, which lets in-flight requests finish. A connection switched to WebSockets then
/// carries its tunnel until that ends.
async fn connection<I>(
    builder: &auto::Builder<LocalExecutor>,
    io: I,
    pipeline: &Rc<RequestPipeline>,
    peer: SocketAddr,
    listener: Listener,
    shutdown: CancellationToken,
) where
    I: hyper::rt::Read + hyper::rt::Write + Unpin + Send + 'static,
{
    let tunnel: Rc<Cell<Option<Tunnel>>> = Rc::default();
    let service = service_fn(|mut req| {
        // Present on an HTTP/1.1 request with `Upgrade`; the pipeline never sees it.
        let client_upgrade = req.extensions_mut().remove::<OnUpgrade>();
        // Open the exchange now, not on first poll, so a dropped request is recorded.
        let handling = pipeline.handle(
            req,
            Client {
                peer: peer.ip(),
                listener: listener.clone(),
            },
        );
        let tunnel = Rc::clone(&tunnel);
        // Hyper keeps room for one in-flight service future in every HTTP/1.1 connection
        // from its first request until it closes, idle or not. Boxed, that room is a
        // pointer and the pipeline's state is allocated only while a request runs.
        Box::pin(async move {
            let mut response = handling.await;
            let upstream_upgrade = response.extensions_mut().remove::<UpstreamUpgrade>();
            if response.status() == StatusCode::SWITCHING_PROTOCOLS
                && let (Some(client), Some(upstream)) = (client_upgrade, upstream_upgrade)
            {
                tunnel.set(Some(Tunnel::new(client, upstream)));
            }
            Ok::<_, Infallible>(response)
        })
    });
    let mut connection = pin!(builder.serve_connection_with_upgrades(io, service));
    let result = tokio::select! {
        result = &mut connection => result,
        _ = shutdown.cancelled() => {
            connection.as_mut().graceful_shutdown();
            connection.await
        }
    };
    if let Err(error) = result {
        log::debug!(event = "proxy.connection_failed", error:% = error; "proxy connection ended with an error");
    }
    if let Some(tunnel) = tunnel.take() {
        tunnel.run(&shutdown).await;
    }
}
