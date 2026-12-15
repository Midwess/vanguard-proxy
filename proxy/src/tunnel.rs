//! Upgraded connections (WebSockets). After the upstream answers `101 Switching Protocols`
//! and the client receives it, bytes are copied in both directions until both sides
//! close, the tunnel idles past the service's read timeout, or the gateway stops.
//!
//! The connection that carried the upgrade request runs the tunnel, so an upgraded
//! connection keeps its listener slot and stays counted as open.

use hyper::upgrade::OnUpgrade;
use hyper_util::rt::TokioIo;
use std::{
    cell::Cell,
    io,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

/// The upstream side of a switched connection, carried from the forwarder to the client
/// connection in the response's extensions.
#[derive(Clone)]
pub struct UpstreamUpgrade {
    pub upgrade: OnUpgrade,
    /// Like Kong's `read_timeout` on an upgraded connection: the tunnel closes after this
    /// long without a byte in either direction.
    pub idle_timeout: Duration,
}

/// Both halves of a tunnel, waiting for their upgrades to complete.
pub struct Tunnel {
    client: OnUpgrade,
    upstream: UpstreamUpgrade,
}

impl Tunnel {
    pub fn new(client: OnUpgrade, upstream: UpstreamUpgrade) -> Self {
        Self { client, upstream }
    }

    /// Copies bytes until the tunnel ends. Dropping either side closes its connection.
    pub async fn run(self, shutdown: &CancellationToken) {
        let UpstreamUpgrade {
            upgrade,
            idle_timeout,
        } = self.upstream;
        let (client, upstream) = match tokio::try_join!(self.client, upgrade) {
            Ok(sides) => sides,
            Err(error) => {
                log::debug!(event = "proxy.tunnel_failed", error:% = error; "connection upgrade did not complete");
                return;
            }
        };
        let activity = Rc::new(Cell::new(Instant::now()));
        let mut client = Active::new(TokioIo::new(client), &activity);
        let mut upstream = Active::new(TokioIo::new(upstream), &activity);
        let reason = tokio::select! {
            result = tokio::io::copy_bidirectional(&mut client, &mut upstream) => match result {
                Ok(_) => "closed",
                Err(error) => {
                    log::debug!(event = "proxy.tunnel_failed", error:% = error; "tunnel copy failed");
                    "failed"
                }
            },
            () = idle(&activity, idle_timeout) => "idle",
            () = shutdown.cancelled() => "shutdown",
        };
        log::debug!(event = "proxy.tunnel_closed", reason = reason; "tunnel closed");
    }
}

/// Resolves once no byte has moved for `limit`.
async fn idle(activity: &Cell<Instant>, limit: Duration) {
    loop {
        let deadline = activity.get() + limit;
        if Instant::now() >= deadline {
            return;
        }
        tokio::time::sleep_until(deadline).await;
    }
}

/// Records the time of every read that returned bytes. Every byte written was read
/// first, so reads alone show activity in both directions.
struct Active<T> {
    io: T,
    activity: Rc<Cell<Instant>>,
}

impl<T> Active<T> {
    fn new(io: T, activity: &Rc<Cell<Instant>>) -> Self {
        Self {
            io,
            activity: Rc::clone(activity),
        }
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for Active<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let polled = Pin::new(&mut self.io).poll_read(cx, buf);
        if matches!(polled, Poll::Ready(Ok(()))) && buf.filled().len() > before {
            self.activity.set(Instant::now());
        }
        polled
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for Active<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}
