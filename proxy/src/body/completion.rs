use crate::{
    pipeline::{
        RequestPipeline,
        exchange::{Outcome, ResponseHead, Termination},
    },
    upstream::headers::remove_internal_headers,
};
use hyper::{
    StatusCode,
    body::{Body, Bytes, Frame, SizeHint},
};
use sec::Components;
use std::{
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
};

/// nginx's and Kong's status for a client that closed the connection before a response.
const CLIENT_CLOSED_REQUEST: u16 = 499;

/// An exchange that has not ended yet. Whoever drops it unfinished — Hyper cancelling the
/// request future, or a response body dropped early — still ends it exactly once.
pub struct OpenExchange {
    pipeline: Rc<RequestPipeline>,
    components: Option<Components>,
    /// Hyper sends no body for `HEAD`, so dropping it unread is a normal end.
    head_only: bool,
    /// The client speaks HTTP/2 (see [`detach_header_values`]).
    http2: bool,
    /// Whether a response head has been handed to Hyper.
    responded: bool,
}

impl OpenExchange {
    pub fn new(
        pipeline: Rc<RequestPipeline>,
        components: Components,
        head_only: bool,
        http2: bool,
    ) -> Self {
        Self {
            pipeline,
            components: Some(components),
            head_only,
            http2,
            responded: false,
        }
    }

    /// Whether the client speaks HTTP/2.
    pub fn http2(&self) -> bool {
        self.http2
    }

    pub fn components(&mut self) -> &mut Components {
        self.components
            .as_mut()
            .expect("an open exchange owns its components until it ends")
    }

    /// Keeps the final gRPC status from the response trailers.
    fn trailers(&mut self, trailers: &hyper::HeaderMap) {
        if let Some(status) = trailers.get("grpc-status")
            && let Some(components) = &self.components
            && let Ok(mut termination) = components.write::<Termination>()
        {
            termination.grpc_status_from(status);
        }
    }

    fn finish(&mut self, outcome: Outcome) {
        let Some(components) = self.components.take() else {
            return;
        };
        if !self.responded
            && let Ok(mut response) = components.write::<ResponseHead>()
        {
            response.status =
                StatusCode::from_u16(CLIENT_CLOSED_REQUEST).expect("499 is a valid status");
        }
        self.pipeline.complete(components, outcome);
    }
}

/// Moves every header value into one allocation of its own, for an HTTP/2 client. The
/// connection's HPACK encoder keeps the values it indexes for as long as the connection
/// lives, and an upstream's values are slices of that upstream connection's read buffer
/// (8 KiB or more), which they would otherwise pin.
pub fn detach_header_values(headers: &mut hyper::HeaderMap) {
    let total: usize = headers.values().map(|value| value.len()).sum();
    if total == 0 {
        return;
    }
    let mut buffer = Vec::with_capacity(total);
    for value in headers.values() {
        buffer.extend_from_slice(value.as_bytes());
    }
    let buffer = Bytes::from(buffer);
    let mut at = 0;
    for value in headers.values_mut() {
        let end = at + value.len();
        let sensitive = value.is_sensitive();
        if let Ok(mut copy) = hyper::header::HeaderValue::from_maybe_shared(buffer.slice(at..end)) {
            copy.set_sensitive(sensitive);
            *value = copy;
        }
        at = end;
    }
}

impl Drop for OpenExchange {
    fn drop(&mut self) {
        self.finish(Outcome::ClientGone);
    }
}

/// The outermost response body. Passes frames through unchanged, except that trailers lose
/// their internal fields, and ends the exchange exactly once: when the body ends,
/// fails, or is dropped by Hyper.
pub struct Completion<B: Body + Unpin> {
    inner: B,
    exchange: OpenExchange,
}

impl<B: Body + Unpin> Completion<B> {
    pub fn new(inner: B, mut exchange: OpenExchange) -> Self {
        exchange.responded = true;
        Self { inner, exchange }
    }
}

impl<B: Body + Unpin> Body for Completion<B> {
    type Data = B::Data;
    type Error = B::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = &mut *self;
        let mut frame = Pin::new(&mut this.inner).poll_frame(cx);
        match &mut frame {
            Poll::Ready(None) => this.exchange.finish(Outcome::Finished),
            Poll::Ready(Some(Err(_))) => this.exchange.finish(Outcome::UpstreamError),
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(trailers) = frame.trailers_mut() {
                    remove_internal_headers(trailers);
                    this.exchange.trailers(trailers);
                }
            }
            Poll::Pending => {}
        }
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

impl<B: Body + Unpin> Drop for Completion<B> {
    fn drop(&mut self) {
        // Hyper stops polling once `is_end_stream` reports the end, so a drained body may
        // never return its final `None`.
        if self.inner.is_end_stream() || self.exchange.head_only {
            self.exchange.finish(Outcome::Finished);
        }
        // Otherwise the exchange's own drop records `ClientGone`.
    }
}

#[cfg(test)]
mod tests {
    use super::detach_header_values;
    use hyper::{
        HeaderMap,
        body::Bytes,
        header::{HeaderName, HeaderValue},
    };

    #[test]
    fn detached_header_values_keep_their_bytes_but_not_the_upstream_buffer() {
        // An upstream response head: values are slices of its connection's read buffer.
        let mut read_buffer = vec![0; 8 * 1024];
        read_buffer[..33].copy_from_slice(b"256application/jsonsession=secret");
        let read_buffer = Bytes::from(read_buffer);
        let value = |range: std::ops::Range<usize>| {
            HeaderValue::from_maybe_shared(read_buffer.slice(range)).unwrap()
        };
        let mut headers = HeaderMap::new();
        headers.insert("content-length", value(0..3));
        headers.insert("content-type", value(3..19));
        headers.append("x-empty", HeaderValue::from_static(""));
        let mut cookie = value(19..33);
        cookie.set_sensitive(true);
        headers.append(HeaderName::from_static("set-cookie"), cookie);
        headers.append(HeaderName::from_static("set-cookie"), value(0..3));
        let before = headers.clone();

        detach_header_values(&mut headers);

        assert_eq!(headers, before);
        assert!(headers["set-cookie"].is_sensitive());
        let buffer = read_buffer.as_ptr_range();
        for value in headers.values() {
            assert!(!buffer.contains(&value.as_bytes().as_ptr()), "{value:?}");
        }
    }
}
