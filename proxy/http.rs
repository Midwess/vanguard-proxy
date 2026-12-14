use http_body_util::Empty;
use hyper::{
    Request, Response, StatusCode,
    body::{Bytes, Incoming},
    rt::Executor,
    service::service_fn,
};
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    server::conn::auto,
};
use std::{convert::Infallible, io, pin::pin, rc::Rc, time::Duration};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use vanguard_connection::listener;

const MAX_CONNECTIONS: usize = 128;

#[derive(Clone, Copy)]
struct LocalExecutor;

impl<F: Future<Output = ()> + 'static> Executor<F> for LocalExecutor {
    fn execute(&self, future: F) {
        tokio::task::spawn_local(future);
    }
}

pub async fn serve(socket: TcpListener, stop: CancellationToken) -> io::Result<()> {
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

    listener::serve(socket, stop, MAX_CONNECTIONS, move |stream, _| {
        let builder = Rc::clone(&builder);
        let shutdown = shutdown.clone();
        async move {
            let mut connection = pin!(builder.serve_connection(TokioIo::new(stream), service_fn(request)));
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

async fn request(request: Request<Incoming>) -> Result<Response<Empty<Bytes>>, Infallible> {
    log::debug!(event = "proxy.route_not_found", method:% = request.method(), status = 404; "no matching proxy route");
    let mut response = Response::new(Empty::new());
    *response.status_mut() = StatusCode::NOT_FOUND;
    Ok(response)
}
