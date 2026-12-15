use crate::{
    pipeline::{RequestPipeline, exchange::Client},
    routing::Listener,
};
use hyper::{rt::Executor, service::service_fn};
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    server::conn::auto,
};
use std::{convert::Infallible, io, pin::pin, rc::Rc, time::Duration};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use vanguard_connection::listener;

pub(super) const MAX_CONNECTIONS: usize = 128;

#[derive(Clone, Copy)]
struct LocalExecutor;

impl<F: Future<Output = ()> + 'static> Executor<F> for LocalExecutor {
    fn execute(&self, future: F) {
        tokio::task::spawn_local(future);
    }
}

pub async fn serve(
    socket: TcpListener,
    stop: CancellationToken,
    pipeline: Rc<RequestPipeline>,
    limit: usize,
) -> io::Result<()> {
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
    let builder = Rc::new(builder);
    let shutdown = stop.clone();

    listener::serve(socket, stop, limit, move |stream, peer| {
        let builder = Rc::clone(&builder);
        let shutdown = shutdown.clone();
        let pipeline = Rc::clone(&pipeline);
        async move {
            // Small h2 frames and response heads must not wait for delayed ACKs.
            if let Err(error) = stream.set_nodelay(true) {
                log::debug!(event = "proxy.nodelay_failed", error:% = error; "could not disable Nagle's algorithm");
            }
            let service = service_fn(|req| {
                // Open the exchange now, not on first poll, so a dropped request is recorded.
                let handling = pipeline.handle(
                    req,
                    Client {
                        peer: peer.ip(),
                        listener: Listener::Proxy,
                    },
                );
                async move { Ok::<_, Infallible>(handling.await) }
            });
            let mut connection = pin!(builder.serve_connection(TokioIo::new(stream), service));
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
        }
    })
    .await
}
