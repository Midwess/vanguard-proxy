//! A new upstream connection's hello: sent in the same write as the first bytes after it,
//! and answered by the first bytes the replica sends back.
//!
//! Writing the hello on its own costs a `write` per new connection before the TLS
//! ClientHello, the HTTP/2 preface or the HTTP/1.1 request head follows in another.
//! [`Preamble`] holds the hello and puts it in front of the first write instead.
//!
//! A replica that refuses the hello writes a refusal ([`crate::hello::REFUSAL_PREFIX`])
//! before closing; one that accepts it answers HTTP. [`Preamble`] looks at the first bytes
//! it reads, below TLS, and records which in the connection's [`HelloAnswer`]. A refusal
//! never reaches Hyper or rustls: the read fails with a [`HelloRefusal`] instead. After
//! the first bytes, reads pass through unchanged.

use crate::hello::{REFUSAL_LEN, REFUSAL_PREFIX, refusal_reason};
use std::{
    fmt,
    io::{self, IoSlice},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU16, Ordering},
    },
    task::{Context, Poll, ready},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// What a replica answered to a connection's hello: nothing yet, HTTP (or TLS), or a
/// refusal. Shared by the connection's stream and everyone holding its sender.
#[derive(Debug, Default)]
pub struct HelloAnswer(AtomicU16);

const UNANSWERED: u16 = 0;
const ACCEPTED: u16 = 1;
/// Set together with the reason code in the low byte.
const REFUSED: u16 = 0x100;

impl HelloAnswer {
    /// Whether the replica sent anything on the connection yet.
    pub fn is_answered(&self) -> bool {
        // An independent value. A caller that reads it after a failed request learned of
        // the failure through Hyper's channels, which order the store before it.
        self.0.load(Ordering::Relaxed) != UNANSWERED
    }

    /// The refusal the replica sent instead of HTTP, if it did.
    pub fn refusal(&self) -> Option<HelloRefusal> {
        let answer = self.0.load(Ordering::Relaxed);
        (answer & REFUSED != 0).then(|| HelloRefusal {
            reason: answer.to_be_bytes()[1],
        })
    }

    fn accepted(&self) {
        self.0.store(ACCEPTED, Ordering::Relaxed);
    }

    fn refused(&self, reason: u8) {
        self.0.store(REFUSED | u16::from(reason), Ordering::Relaxed);
    }
}

/// A replica's refusal of a connection hello, with the reason code it gave.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HelloRefusal {
    pub reason: u8,
}

impl HelloRefusal {
    /// The reason's name, for logs.
    pub fn reason(self) -> &'static str {
        refusal_reason(self.reason)
    }

    /// The refusal inside `error`, when a refusal ended the read that failed.
    pub fn of(error: &io::Error) -> Option<Self> {
        error
            .get_ref()
            .and_then(|inner| inner.downcast_ref::<HelloRefusal>())
            .copied()
    }
}

impl fmt::Display for HelloRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the replica refused the connection hello ({})",
            self.reason()
        )
    }
}

impl std::error::Error for HelloRefusal {}

/// How far reading the replica's first bytes has got.
enum FirstRead {
    /// Nothing read yet.
    Waiting,
    /// The bytes held so far are the start of a refusal, which arrived split.
    Holding,
    /// The held bytes turned out to be something else; they go to the reader first.
    Releasing { from: u8 },
    /// Every read passes through.
    Done,
}

/// A stream that sends `preamble` before anything written to it, coalesced with the first
/// write, and reads the replica's answer to it from the first bytes it receives.
pub struct Preamble<S> {
    inner: S,
    preamble: Vec<u8>,
    /// Bytes of `preamble` already written.
    sent: usize,
    answer: Arc<HelloAnswer>,
    first_read: FirstRead,
    /// The start of a refusal that arrived in pieces; rarely used.
    held: [u8; REFUSAL_LEN],
    held_len: u8,
}

impl<S> Preamble<S> {
    pub fn new(inner: S, preamble: Vec<u8>, answer: Arc<HelloAnswer>) -> Self {
        Self {
            inner,
            preamble,
            sent: 0,
            answer,
            first_read: FirstRead::Waiting,
            held: [0; REFUSAL_LEN],
            held_len: 0,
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

    /// Records a refusal and fails the read with it.
    fn refuse(&mut self, reason: u8) -> Poll<io::Result<()>> {
        self.first_read = FirstRead::Done;
        self.answer.refused(reason);
        Poll::Ready(Err(io::Error::new(
            io::ErrorKind::ConnectionRefused,
            HelloRefusal { reason },
        )))
    }

    /// Hands held bytes from `from` on to `buffer`, as many as fit.
    fn release(&mut self, from: u8, buffer: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let (from, end) = (usize::from(from), usize::from(self.held_len));
        let count = buffer.remaining().min(end - from);
        buffer.put_slice(&self.held[from..from + count]);
        self.first_read = if from + count == end {
            FirstRead::Done
        } else {
            FirstRead::Releasing {
                from: u8::try_from(from + count).expect("at most REFUSAL_LEN"),
            }
        };
        Poll::Ready(Ok(()))
    }
}

/// What the first bytes a replica sent say.
#[derive(Debug, PartialEq, Eq)]
enum Opening {
    Refusal(u8),
    /// The start of a refusal, or nothing yet.
    Partial,
    Other,
}

fn opening(bytes: &[u8]) -> Opening {
    let compared = bytes.len().min(REFUSAL_PREFIX.len());
    if bytes[..compared] != REFUSAL_PREFIX[..compared] {
        Opening::Other
    } else if bytes.len() > REFUSAL_PREFIX.len() {
        Opening::Refusal(bytes[REFUSAL_PREFIX.len()])
    } else {
        Opening::Partial
    }
}

impl<S: AsyncRead + Unpin> Preamble<S> {
    /// A read before the replica's answer is known.
    fn poll_first_read(
        &mut self,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        loop {
            match self.first_read {
                FirstRead::Waiting => {
                    if buffer.remaining() < REFUSAL_LEN {
                        // Hyper and rustls read into buffers of kilobytes; a reader this
                        // small gets its bytes unchecked.
                        self.first_read = FirstRead::Done;
                        continue;
                    }
                    let start = buffer.filled().len();
                    ready!(Pin::new(&mut self.inner).poll_read(cx, buffer))?;
                    let read = &buffer.filled()[start..];
                    if read.is_empty() {
                        // Closed without a byte: no answer at all.
                        self.first_read = FirstRead::Done;
                        return Poll::Ready(Ok(()));
                    }
                    match opening(read) {
                        Opening::Other => {
                            self.first_read = FirstRead::Done;
                            self.answer.accepted();
                            return Poll::Ready(Ok(()));
                        }
                        Opening::Refusal(reason) => {
                            buffer.set_filled(start);
                            return self.refuse(reason);
                        }
                        Opening::Partial => {
                            let held = read.len();
                            self.held[..held].copy_from_slice(read);
                            self.held_len = u8::try_from(held).expect("shorter than a refusal");
                            buffer.set_filled(start);
                            self.first_read = FirstRead::Holding;
                        }
                    }
                }
                FirstRead::Holding => {
                    // Only the rest of a refusal, so nothing past it is read here.
                    let held = usize::from(self.held_len);
                    let mut rest = ReadBuf::new(&mut self.held[held..]);
                    ready!(Pin::new(&mut self.inner).poll_read(cx, &mut rest))?;
                    let read = rest.filled().len();
                    if read == 0 {
                        // Closed after the start of a refusal: hand it over as it is.
                        self.answer.accepted();
                        return self.release(0, buffer);
                    }
                    self.held_len = u8::try_from(held + read).expect("at most REFUSAL_LEN");
                    match opening(&self.held[..held + read]) {
                        Opening::Refusal(reason) => return self.refuse(reason),
                        Opening::Partial => {}
                        Opening::Other => {
                            self.answer.accepted();
                            return self.release(0, buffer);
                        }
                    }
                }
                FirstRead::Releasing { from } => return self.release(from, buffer),
                FirstRead::Done => return Pin::new(&mut self.inner).poll_read(cx, buffer),
            }
        }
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

impl<S: AsyncRead + Unpin> Preamble<S> {
    /// The error a write that failed with `error` reports. A replica that refuses the
    /// hello closes the connection; Vanguard's next write can then fail on the reset
    /// before it read the refusal, which still waits in the receive buffer. While the
    /// answer is unknown this reads it, so the write fails with the refusal instead. The
    /// reset makes the socket readable, so waiting for it is brief; the write is retried
    /// when it is, fails again, and the read then finds what arrived.
    fn write_failed(&mut self, cx: &mut Context<'_>, error: io::Error) -> Poll<io::Error> {
        let reset = matches!(
            error.kind(),
            io::ErrorKind::BrokenPipe
                | io::ErrorKind::ConnectionReset
                | io::ErrorKind::ConnectionAborted
        );
        loop {
            if !reset || !matches!(self.first_read, FirstRead::Waiting | FirstRead::Holding) {
                return Poll::Ready(error);
            }
            let held = usize::from(self.held_len);
            let mut rest = ReadBuf::new(&mut self.held[held..]);
            match Pin::new(&mut self.inner).poll_read(cx, &mut rest) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(())) if !rest.filled().is_empty() => {}
                Poll::Ready(_) => {
                    // Nothing came before the reset: no answer at all.
                    self.first_read = FirstRead::Done;
                    return Poll::Ready(error);
                }
            }
            let read = rest.filled().len();
            self.held_len = u8::try_from(held + read).expect("at most REFUSAL_LEN");
            match opening(&self.held[..held + read]) {
                Opening::Refusal(reason) => {
                    self.first_read = FirstRead::Done;
                    self.answer.refused(reason);
                    return Poll::Ready(io::Error::new(
                        io::ErrorKind::ConnectionRefused,
                        HelloRefusal { reason },
                    ));
                }
                Opening::Partial => self.first_read = FirstRead::Holding,
                Opening::Other => {
                    self.answer.accepted();
                    self.first_read = FirstRead::Releasing { from: 0 };
                    return Poll::Ready(error);
                }
            }
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Preamble<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        match this.first_read {
            FirstRead::Done => Pin::new(&mut this.inner).poll_read(cx, buffer),
            _ => this.poll_first_read(cx, buffer),
        }
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncWrite for Preamble<S> {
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
                return match ready!(Pin::new(&mut this.inner).poll_write_vectored(cx, buffers)) {
                    Ok(written) => Poll::Ready(Ok(written)),
                    Err(error) => this.write_failed(cx, error).map(Err),
                };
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
                match ready!(Pin::new(&mut this.inner).poll_write_vectored(cx, &slices[..count])) {
                    Ok(written) => written,
                    Err(error) => return this.write_failed(cx, error).map(Err),
                };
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
        let flushed = match ready!(this.poll_send_preamble(cx)) {
            Ok(()) => ready!(Pin::new(&mut this.inner).poll_flush(cx)),
            Err(error) => Err(error),
        };
        match flushed {
            Ok(()) => Poll::Ready(Ok(())),
            Err(error) => this.write_failed(cx, error).map(Err),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let shut = match ready!(this.poll_send_preamble(cx)) {
            Ok(()) => ready!(Pin::new(&mut this.inner).poll_shutdown(cx)),
            Err(error) => Err(error),
        };
        match shut {
            Ok(()) => Poll::Ready(Ok(())),
            Err(error) => this.write_failed(cx, error).map(Err),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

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

    impl AsyncRead for Recorder {
        fn poll_read(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            _: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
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

    /// Yields one chunk per read, then the end of the stream.
    struct Chunks(VecDeque<Vec<u8>>);

    impl Chunks {
        fn of(chunks: &[&[u8]]) -> Self {
            Self(chunks.iter().map(|chunk| chunk.to_vec()).collect())
        }
    }

    impl AsyncRead for Chunks {
        fn poll_read(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buffer: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            let this = self.get_mut();
            if let Some(mut chunk) = this.0.pop_front() {
                let fits = chunk.len().min(buffer.remaining());
                buffer.put_slice(&chunk[..fits]);
                if fits < chunk.len() {
                    this.0.push_front(chunk.split_off(fits));
                }
            }
            Poll::Ready(Ok(()))
        }
    }

    /// Reads everything `chunks` yields through a [`Preamble`], and what it recorded.
    async fn answered(chunks: &[&[u8]]) -> (io::Result<Vec<u8>>, Arc<HelloAnswer>) {
        let answer = Arc::new(HelloAnswer::default());
        let mut stream = Preamble::new(Chunks::of(chunks), Vec::new(), Arc::clone(&answer));
        let mut received = Vec::new();
        let read = stream.read_to_end(&mut received).await.map(|_| received);
        (read, answer)
    }

    fn refusal(reason: u8) -> Vec<u8> {
        crate::hello::testing::refusal(reason).to_vec()
    }

    #[tokio::test]
    async fn a_refusal_fails_the_read_and_is_recorded() {
        let (read, answer) = answered(&[&refusal(9)]).await;
        let error = read.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
        assert_eq!(HelloRefusal::of(&error), Some(HelloRefusal { reason: 9 }));
        assert_eq!(answer.refusal(), Some(HelloRefusal { reason: 9 }));
        assert!(answer.is_answered());
    }

    #[tokio::test]
    async fn a_refusal_in_pieces_is_still_a_refusal() {
        let whole = refusal(10);
        let (read, answer) = answered(&[&whole[..3], &whole[3..14], &whole[14..]]).await;
        assert!(read.is_err());
        assert_eq!(
            answer.refusal().map(HelloRefusal::reason),
            Some("wrong_replica")
        );
    }

    #[tokio::test]
    async fn an_http_answer_passes_through_and_accepts_the_hello() {
        let response = b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n";
        let (read, answer) = answered(&[response, b"more"]).await;
        assert_eq!(read.unwrap(), [&response[..], b"more"].concat());
        assert!(answer.is_answered());
        assert_eq!(answer.refusal(), None);
        // An HTTP/2 server's first frame, SETTINGS.
        let settings = [0, 0, 6, 4, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 100];
        let (read, answer) = answered(&[&settings]).await;
        assert_eq!(read.unwrap(), settings);
        assert!(answer.is_answered() && answer.refusal().is_none());
    }

    #[tokio::test]
    async fn bytes_that_only_start_like_a_refusal_arrive_whole_and_in_order() {
        let (read, answer) = answered(&[b"\r\n\r", b"\n\0\r\nRE", b"PLY and the rest"]).await;
        assert_eq!(read.unwrap(), b"\r\n\r\n\0\r\nREPLY and the rest");
        assert!(answer.is_answered() && answer.refusal().is_none());
        // The start of a refusal, then the connection closes.
        let (read, answer) = answered(&[b"\r\n\r\n\0"]).await;
        assert_eq!(read.unwrap(), b"\r\n\r\n\0");
        assert!(answer.refusal().is_none());
    }

    #[tokio::test]
    async fn a_connection_closed_without_a_byte_leaves_the_hello_unanswered() {
        let (read, answer) = answered(&[]).await;
        assert!(read.unwrap().is_empty());
        assert!(!answer.is_answered());
        assert_eq!(answer.refusal(), None);
    }

    /// Fails every write as reset, and yields `chunks` to reads after the first read,
    /// which waits as a socket does before the reactor saw it readable.
    struct Reset(Chunks, bool);

    impl AsyncRead for Reset {
        fn poll_read(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buffer: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            let this = self.get_mut();
            if !this.1 {
                this.1 = true;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            Pin::new(&mut this.0).poll_read(cx, buffer)
        }
    }

    impl AsyncWrite for Reset {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            _: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()))
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()))
        }
    }

    #[tokio::test]
    async fn a_write_reset_after_a_refusal_fails_with_the_refusal() {
        let answer = Arc::new(HelloAnswer::default());
        let whole = refusal(9);
        let reset = Reset(Chunks::of(&[&whole[..5], &whole[5..]]), false);
        let mut stream = Preamble::new(reset, Vec::new(), Arc::clone(&answer));
        let error = stream.write_all(b"PRI * HTTP/2.0").await.unwrap_err();
        assert_eq!(HelloRefusal::of(&error), Some(HelloRefusal { reason: 9 }));
        assert_eq!(answer.refusal(), Some(HelloRefusal { reason: 9 }));
        // Without a refusal behind it, the reset stays a reset.
        let answer = Arc::new(HelloAnswer::default());
        let reset = Reset(Chunks::of(&[]), false);
        let mut stream = Preamble::new(reset, Vec::new(), Arc::clone(&answer));
        let error = stream.write_all(b"GET").await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
        assert!(!answer.is_answered());
    }

    #[tokio::test]
    async fn the_hello_and_the_first_write_go_out_in_one_write() {
        let mut stream = Preamble::new(Recorder::new(&[]), b"HELLO".to_vec(), Arc::default());
        stream.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
        stream.write_all(b"more").await.unwrap();
        assert_eq!(stream.inner.written, b"HELLOGET / HTTP/1.1\r\n\r\nmore");
        assert_eq!(stream.inner.writes, 2);
    }

    #[tokio::test]
    async fn short_writes_finish_the_hello_before_any_data() {
        // The socket takes 3 bytes, then 2 (the rest of the hello), then 4, then the rest.
        let mut stream =
            Preamble::new(Recorder::new(&[3, 2, 4]), b"HELLO".to_vec(), Arc::default());
        stream.write_all(b"request").await.unwrap();
        assert_eq!(stream.inner.written, b"HELLOrequest");
    }

    #[tokio::test]
    async fn vectored_writes_keep_their_order() {
        let mut stream = Preamble::new(Recorder::new(&[]), b"HI".to_vec(), Arc::default());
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
        let mut stream = Preamble::new(Recorder::new(&[2]), b"HELLO".to_vec(), Arc::default());
        stream.flush().await.unwrap();
        assert_eq!(stream.inner.written, b"HELLO");
        stream.write_all(b"x").await.unwrap();
        assert_eq!(stream.inner.written, b"HELLOx");
    }
}
