//! A new upstream connection's hello, sent in the same write as the first bytes after it.
//!
//! Writing the hello on its own costs a `write` per new connection before the TLS
//! ClientHello, the HTTP/2 preface or the HTTP/1.1 request head follows in another.
//! [`Preamble`] holds the hello and puts it in front of the first write instead.

use std::{
    io::{self, IoSlice},
    pin::Pin,
    task::{Context, Poll, ready},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// A stream that sends `preamble` before anything written to it, coalesced with the first
/// write. Reads pass through.
pub struct Preamble<S> {
    inner: S,
    preamble: Vec<u8>,
    /// Bytes of `preamble` already written.
    sent: usize,
}

impl<S> Preamble<S> {
    pub fn new(inner: S, preamble: Vec<u8>) -> Self {
        Self {
            inner,
            preamble,
            sent: 0,
        }
    }

    fn pending(&self) -> &[u8] {
        &self.preamble[self.sent..]
    }

    /// Counts `written` bytes of a write that started with the rest of the preamble, and
    /// returns how many of them belong to the caller's data.
    fn advance(&mut self, written: usize) -> usize {
        let preamble = self.pending().len().min(written);
        self.sent += preamble;
        if self.pending().is_empty() {
            // The hello is sent; its bytes are not needed again.
            self.preamble = Vec::new();
            self.sent = 0;
        }
        written - preamble
    }
}

impl<S: AsyncWrite + Unpin> Preamble<S> {
    /// Writes what is left of the preamble on its own, for a flush or shutdown that comes
    /// before any data.
    fn poll_send_preamble(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while !self.pending().is_empty() {
            let written =
                ready!(Pin::new(&mut self.inner).poll_write(cx, &self.preamble[self.sent..]))?;
            if written == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
            self.advance(written);
        }
        Poll::Ready(Ok(()))
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Preamble<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buffer)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Preamble<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.poll_write_vectored(cx, &[IoSlice::new(buffer)])
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffers: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        loop {
            if this.pending().is_empty() {
                return Pin::new(&mut this.inner).poll_write_vectored(cx, buffers);
            }
            // At most the preamble and the first two buffers: the hello and a request head
            // or a TLS record. Later buffers go in the next write.
            let mut slices = [IoSlice::new(&[]); 3];
            slices[0] = IoSlice::new(&this.preamble[this.sent..]);
            let mut count = 1;
            for buffer in buffers.iter().filter(|buffer| !buffer.is_empty()).take(2) {
                slices[count] = IoSlice::new(buffer);
                count += 1;
            }
            let written =
                ready!(Pin::new(&mut this.inner).poll_write_vectored(cx, &slices[..count]))?;
            if written == 0 {
                return Poll::Ready(Ok(0));
            }
            let data = this.advance(written);
            if data > 0 || count == 1 {
                return Poll::Ready(Ok(data));
            }
            // Only part of the hello went out, or exactly all of it: none of the caller's
            // bytes are written yet, so write again.
        }
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        ready!(this.poll_send_preamble(cx))?;
        Pin::new(&mut this.inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        ready!(this.poll_send_preamble(cx))?;
        Pin::new(&mut this.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use tokio::io::AsyncWriteExt;

    /// Accepts at most the next limit's bytes per write, counting writes.
    struct Recorder {
        written: Vec<u8>,
        limits: VecDeque<usize>,
        writes: usize,
    }

    impl Recorder {
        fn new(limits: &[usize]) -> Self {
            Self {
                written: Vec::new(),
                limits: limits.iter().copied().collect(),
                writes: 0,
            }
        }
    }

    impl AsyncWrite for Recorder {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buffer: &[u8],
        ) -> Poll<io::Result<usize>> {
            self.poll_write_vectored(cx, &[IoSlice::new(buffer)])
        }

        fn poll_write_vectored(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buffers: &[IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            let this = self.get_mut();
            this.writes += 1;
            let mut limit = this.limits.pop_front().unwrap_or(usize::MAX);
            let before = this.written.len();
            for buffer in buffers {
                let take = buffer.len().min(limit);
                this.written.extend_from_slice(&buffer[..take]);
                limit -= take;
            }
            Poll::Ready(Ok(this.written.len() - before))
        }

        fn is_write_vectored(&self) -> bool {
            true
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn the_hello_and_the_first_write_go_out_in_one_write() {
        let mut stream = Preamble::new(Recorder::new(&[]), b"HELLO".to_vec());
        stream.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
        stream.write_all(b"more").await.unwrap();
        assert_eq!(stream.inner.written, b"HELLOGET / HTTP/1.1\r\n\r\nmore");
        assert_eq!(stream.inner.writes, 2);
    }

    #[tokio::test]
    async fn short_writes_finish_the_hello_before_any_data() {
        // The socket takes 3 bytes, then 2 (the rest of the hello), then 4, then the rest.
        let mut stream = Preamble::new(Recorder::new(&[3, 2, 4]), b"HELLO".to_vec());
        stream.write_all(b"request").await.unwrap();
        assert_eq!(stream.inner.written, b"HELLOrequest");
    }

    #[tokio::test]
    async fn vectored_writes_keep_their_order() {
        let mut stream = Preamble::new(Recorder::new(&[]), b"HI".to_vec());
        let buffers = [
            IoSlice::new(b"a"),
            IoSlice::new(b""),
            IoSlice::new(b"bc"),
            IoSlice::new(b"d"),
        ];
        let written = stream.write_vectored(&buffers).await.unwrap();
        // The hello and the first two non-empty buffers.
        assert_eq!(written, 3);
        assert_eq!(stream.inner.written, b"HIabc");
    }

    #[tokio::test]
    async fn a_flush_before_any_data_sends_the_hello() {
        let mut stream = Preamble::new(Recorder::new(&[2]), b"HELLO".to_vec());
        stream.flush().await.unwrap();
        assert_eq!(stream.inner.written, b"HELLO");
        stream.write_all(b"x").await.unwrap();
        assert_eq!(stream.inner.written, b"HELLOx");
    }
}
