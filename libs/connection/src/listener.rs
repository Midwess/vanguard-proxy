//! Bounded TCP connection handling for listeners on a shared Tokio `LocalSet`.

use std::{io, net::SocketAddr, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinSet,
    time,
};
use tokio_util::sync::CancellationToken;

const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(100);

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
    serve_from(listener, stop, limit, connect).await
}

/// The source of accepted sockets; tests substitute failures the OS rarely produces on demand.
trait Accept {
    fn accept(&mut self) -> impl Future<Output = io::Result<(TcpStream, SocketAddr)>>;
}

impl Accept for TcpListener {
    fn accept(&mut self) -> impl Future<Output = io::Result<(TcpStream, SocketAddr)>> {
        TcpListener::accept(self)
    }
}

async fn serve_from<F>(
    mut listener: impl Accept,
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
            accepted = listener.accept(), if connections.len() < limit => match accepted {
                Ok((stream, peer)) => {
                    connections.spawn_local(connect(stream, peer));
                }
                Err(error) => {
                    // Accept failures describe one pending connection or a temporary resource
                    // shortage, not the listener. Back off on shortages so the loop cannot spin.
                    log::warn!(event = "connection.accept_failed", error:% = error; "could not accept a connection");
                    if !matches!(
                        error.kind(),
                        io::ErrorKind::ConnectionAborted
                            | io::ErrorKind::ConnectionReset
                            | io::ErrorKind::Interrupted
                    ) {
                        tokio::select! {
                            biased;
                            _ = stop.cancelled() => break,
                            _ = time::sleep(ACCEPT_RETRY_DELAY) => {}
                        }
                    }
                }
            },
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

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        task::LocalSet,
    };

    /// Fails the first accept the way an exhausted descriptor table does, then accepts normally.
    struct FailOnce {
        listener: TcpListener,
        failed: bool,
    }

    impl Accept for FailOnce {
        async fn accept(&mut self) -> io::Result<(TcpStream, SocketAddr)> {
            if !self.failed {
                self.failed = true;
                return Err(io::Error::other("too many open files"));
            }
            self.listener.accept().await
        }
    }

    #[tokio::test]
    async fn a_failed_accept_does_not_stop_the_listener() -> io::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let stop = CancellationToken::new();
        let acceptor = FailOnce {
            listener,
            failed: false,
        };

        LocalSet::new()
            .run_until(async {
                let serving = tokio::task::spawn_local(serve_from(
                    acceptor,
                    stop.clone(),
                    4,
                    |mut stream, _| async move {
                        let _ = stream.write_all(b"ok").await;
                    },
                ));

                let mut client = TcpStream::connect(addr).await?;
                let mut reply = [0; 2];
                time::timeout(Duration::from_secs(2), client.read_exact(&mut reply)).await??;
                assert_eq!(&reply, b"ok");
                assert!(
                    !serving.is_finished(),
                    "listener stopped after one accept error"
                );

                stop.cancel();
                serving.await.map_err(io::Error::other)?
            })
            .await
    }
}
