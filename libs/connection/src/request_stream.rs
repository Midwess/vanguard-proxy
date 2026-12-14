use super::buffer::Buffer;
use http::HeaderMap;
use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, ReadBuf};

/// Replays bytes consumed during inspection, then reads directly from the socket.
pub(super) struct RequestStream<R> {
    reader: R,
    url: String,
    headers: HeaderMap,
    prefix: Option<(Buffer, usize)>,
}

impl<R> RequestStream<R> {
    pub(super) fn new(reader: R, url: String, headers: HeaderMap, prefix: Option<Buffer>) -> Self {
        Self {
            reader,
            url,
            headers,
            prefix: prefix.map(|buffer| (buffer, 0)),
        }
    }

    pub(super) fn into_inner(self) -> io::Result<R> {
        if self.prefix.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "consume prefetched request bytes before taking the socket",
            ));
        }
        Ok(self.reader)
    }

    pub(super) fn reader_mut(&mut self) -> &mut R {
        &mut self.reader
    }

    pub(super) fn url(&self) -> &str {
        &self.url
    }

    pub(super) fn headers(&self) -> &HeaderMap {
        &self.headers
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for RequestStream<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let stream = self.get_mut();
        if buffer.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let Some((prefix, offset)) = &mut stream.prefix else {
            return Pin::new(&mut stream.reader).poll_read(cx, buffer);
        };

        let remaining = &prefix.bytes[*offset..];
        let count = buffer.remaining().min(remaining.len());
        buffer.put_slice(&remaining[..count]);
        *offset += count;
        if *offset == prefix.bytes.len() {
            stream.prefix = None;
        }
        Poll::Ready(Ok(()))
    }
}
