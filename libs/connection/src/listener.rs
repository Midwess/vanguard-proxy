//! Bounded TCP connection handling for listeners on a shared Tokio `LocalSet`.

use std::{cell::Cell, io, net::SocketAddr, rc::Rc, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::Notify,
    task::JoinSet,
    time,
};
use tokio_util::sync::CancellationToken;

const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(100);

/// How many connections the listeners sharing it may hold open together on one thread.
/// A listener at the limit stops accepting; further connections wait in the kernel's
/// accept queue, without memory in the process, until a connection closes.
pub struct ConnectionBudget {
    limit: usize,
    open: Cell<usize>,
    /// Woken when a connection closes while the budget was full.
    freed: Notify,
}

impl ConnectionBudget {
    pub fn new(limit: usize) -> Rc<Self> {
        Rc::new(Self {
            limit,
            open: Cell::new(0),
            freed: Notify::new(),
        })
    }

    /// Connections open now under this budget.
    pub fn open(&self) -> usize {
        self.open.get()
    }

    /// Returns once a connection fits under the limit.
    async fn room(&self) {
        loop {
            // Created before the check, so a release between the two is not missed.
            let freed = self.freed.notified();
            if self.open.get() < self.limit {
                return;
            }
            freed.await;
        }
    }

    /// Counts one connection until the returned slot drops, waiting for room first.
    async fn take(self: &Rc<Self>) -> Slot {
        self.room().await;
        self.open.set(self.open.get() + 1);
        Slot(Rc::clone(self))
    }
}

/// One open connection's share of its [`ConnectionBudget`].
struct Slot(Rc<ConnectionBudget>);

pin_project_lite::pin_project! {
    /// A connection's future holding its slot until it completes. A struct rather than an
    /// `async` block, which would store the connection's future twice in the task.
    struct Counted<F> {
        #[pin]
        connection: F,
        slot: Option<Slot>,
    }
}

impl<F: Future<Output = ()>> Future for Counted<F> {
    type Output = ();

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        let this = self.project();
        let done = this.connection.poll(cx);
        if done.is_ready() {
            this.slot.take();
        }
        done
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        let budget = &self.0;
        let was_full = budget.open.get() >= budget.limit;
        budget.open.set(budget.open.get() - 1);
        if was_full {
            budget.freed.notify_waiters();
        }
    }
}

/// Accepts connections while `budget` has room, until cancellation, then gives active
/// tasks time to drain. Call this from a Tokio `LocalSet`; the connection futures stay on
/// that thread. Listeners on the same thread may share one budget.
pub async fn serve<F>(
    listener: TcpListener,
    stop: CancellationToken,
    budget: Rc<ConnectionBudget>,
    connect: impl Fn(TcpStream, SocketAddr) -> F,
) -> io::Result<()>
where
    F: Future<Output = ()> + 'static,
{
    serve_from(listener, stop, budget, connect).await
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
    budget: Rc<ConnectionBudget>,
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
            accepted = async {
                budget.room().await;
                listener.accept().await
            } => match accepted {
                Ok((stream, peer)) => {
                    // Another listener on this budget may have taken the last slot while
                    // this one accepted; the connection then waits here for the next one.
                    let slot = tokio::select! {
                        biased;
                        _ = stop.cancelled() => break,
                        slot = budget.take() => slot,
                    };
                    connections.spawn_local(Counted {
                        connection: connect(stream, peer),
                        slot: Some(slot),
                    });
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
                    ConnectionBudget::new(4),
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

    /// Says `ok`, then holds the connection until the client closes it.
    async fn hold(mut stream: TcpStream) {
        let _ = stream.write_all(b"ok").await;
        let mut rest = Vec::new();
        let _ = stream.read_to_end(&mut rest).await;
    }

    /// Connects and returns whether the server answered within `wait`.
    async fn answered(stream: &mut TcpStream, wait: Duration) -> bool {
        let mut reply = [0; 2];
        matches!(
            time::timeout(wait, stream.read_exact(&mut reply)).await,
            Ok(Ok(_))
        )
    }

    #[tokio::test]
    async fn listeners_sharing_a_budget_are_bounded_together() -> io::Result<()> {
        let first = TcpListener::bind("127.0.0.1:0").await?;
        let second = TcpListener::bind("127.0.0.1:0").await?;
        let (first_addr, second_addr) = (first.local_addr()?, second.local_addr()?);
        let stop = CancellationToken::new();
        let budget = ConnectionBudget::new(2);

        LocalSet::new()
            .run_until(async {
                let serving = [
                    tokio::task::spawn_local(serve(first, stop.clone(), Rc::clone(&budget), {
                        |stream, _| hold(stream)
                    })),
                    tokio::task::spawn_local(serve(second, stop.clone(), Rc::clone(&budget), {
                        |stream, _| hold(stream)
                    })),
                ];
                let mut a = TcpStream::connect(first_addr).await?;
                assert!(answered(&mut a, Duration::from_secs(2)).await);
                let mut b = TcpStream::connect(second_addr).await?;
                assert!(answered(&mut b, Duration::from_secs(2)).await);
                assert_eq!(budget.open(), 2);

                // Over the budget on either listener: the kernel completes the TCP
                // handshake, but nothing answers.
                let mut waiting = TcpStream::connect(second_addr).await?;
                assert!(!answered(&mut waiting, Duration::from_millis(300)).await);
                let mut also_waiting = TcpStream::connect(first_addr).await?;
                assert!(!answered(&mut also_waiting, Duration::from_millis(100)).await);

                // A connection closing on one listener frees room for the other's.
                drop(a);
                let served_first = tokio::select! {
                    served = answered(&mut waiting, Duration::from_secs(2)) => (served, false),
                    served = answered(&mut also_waiting, Duration::from_secs(2)) => (served, true),
                };
                assert!(served_first.0, "a waiting connection is served");
                assert_eq!(budget.open(), 2);
                drop(b);
                let later = if served_first.1 {
                    &mut waiting
                } else {
                    &mut also_waiting
                };
                assert!(answered(later, Duration::from_secs(2)).await);

                stop.cancel();
                drop((waiting, also_waiting));
                for serving in serving {
                    serving.await.map_err(io::Error::other)??;
                }
                assert_eq!(budget.open(), 0);
                Ok(())
            })
            .await
    }
}
