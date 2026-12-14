use super::request_stream::RequestStream;
use http::{HeaderMap, Method};
use socket2::SockRef;
use std::{
    io,
    net::{Shutdown, SocketAddr},
    pin::Pin,
    task::{Context, Poll},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::TcpStream,
};

/// An inspected socket that still yields the original wire bytes on reads.
pub struct Connection {
    peer_addr: SocketAddr,
    method: Method,
    stream: RequestStream<TcpStream>,
}

impl Connection {
    pub(super) fn new(
        peer_addr: SocketAddr,
        method: Method,
        stream: RequestStream<TcpStream>,
    ) -> Self {
        Self {
            peer_addr,
            method,
            stream,
        }
    }

    pub fn peer_addr(&self) -> SocketAddr {
        self.peer_addr
    }

    pub fn method(&self) -> &Method {
        &self.method
    }

    pub fn url(&self) -> &str {
        self.stream.url()
    }

    pub fn headers(&self) -> &HeaderMap {
        self.stream.headers()
    }

    /// Writes a complete buffer. Canceling a pending write shuts down the socket.
    pub async fn write_all(&mut self, buffer: &[u8]) -> io::Result<()> {
        let socket = self.stream.reader_mut();
        let mut pending = PendingWrite(Some(socket));
        let result = pending
            .0
            .as_mut()
            .expect("pending write")
            .write_all(buffer)
            .await;
        pending.0 = None;
        result
    }

    /// Takes the native stream once the prefetched bytes have been consumed.
    pub fn into_stream(self) -> io::Result<TcpStream> {
        self.stream.into_inner()
    }
}

struct PendingWrite<'a>(Option<&'a mut TcpStream>);

impl Drop for PendingWrite<'_> {
    fn drop(&mut self) {
        if let Some(socket) = self.0.as_deref() {
            let _ = SockRef::from(socket).shutdown(Shutdown::Both);
        }
    }
}

impl AsyncRead for Connection {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_read(cx, buffer)
    }
}

impl AsyncWrite for Connection {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(self.get_mut().stream.reader_mut()).poll_write(cx, buffer)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(self.get_mut().stream.reader_mut()).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(self.get_mut().stream.reader_mut()).poll_shutdown(cx)
    }
}
