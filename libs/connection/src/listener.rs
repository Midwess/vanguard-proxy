//! Bounded TCP connection handling for listeners on a shared Tokio `LocalSet`.

use std::{io, net::SocketAddr, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinSet,
    time,
};
use tokio_util::sync::CancellationToken;

const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Accepts connections until cancellation, then gives active tasks time to drain.
/// Call this from a Tokio `LocalSet`; the connection futures stay on that thread.
pub async fn serve<F>(
    listener: TcpListener,
    stop: CancellationToken,
    limit: usize,
    connect: impl Fn(TcpStream, SocketAddr) -> F,
) -> io::Result<()>
where
    F: Future<Output = ()> + 'static,
{
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            finished = connections.join_next(), if !connections.is_empty() => {
                if let Some(Err(error)) = finished {
                    log::error!(event = "connection.task_failed", error:% = error; "connection task failed");
                }
            }
            accepted = listener.accept(), if connections.len() < limit => {
                let (stream, peer) = accepted?;
                connections.spawn_local(connect(stream, peer));
            }
        }
    }

    drop(listener);
    if time::timeout(DRAIN_TIMEOUT, async {
        while connections.join_next().await.is_some() {}
    })
    .await
    .is_err()
    {
        connections.shutdown().await;
    }
    Ok(())
}
