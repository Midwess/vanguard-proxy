use crate::pipeline::{RequestPipeline, exchange::Outcome};
use hyper::body::{Body, Frame, SizeHint};
use sec::Components;
use std::{
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
};

/// The outermost response body. Passes frames through unchanged and ends the exchange
/// exactly once: when the body ends, fails, or is dropped by Hyper.
pub struct Completion<B: Body + Unpin> {
    inner: B,
    exchange: Option<OpenExchange>,
}

struct OpenExchange {
    pipeline: Rc<RequestPipeline>,
    components: Components,
    /// Hyper sends no body for `HEAD`, so dropping it unread is a normal end.
    head_only: bool,
}

impl<B: Body + Unpin> Completion<B> {
    pub fn new(
        inner: B,
        pipeline: Rc<RequestPipeline>,
        components: Components,
        head_only: bool,
    ) -> Self {
        Self {
            inner,
            exchange: Some(OpenExchange {
                pipeline,
                components,
                head_only,
            }),
        }
    }

    fn finish(&mut self, outcome: Outcome) {
        if let Some(exchange) = self.exchange.take() {
            exchange.pipeline.complete(exchange.components, outcome);
        }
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
        let frame = Pin::new(&mut this.inner).poll_frame(cx);
        match &frame {
            Poll::Ready(None) => this.finish(Outcome::Finished),
            Poll::Ready(Some(Err(_))) => this.finish(Outcome::UpstreamError),
            Poll::Ready(Some(Ok(_))) | Poll::Pending => {}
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
        let finished = self.inner.is_end_stream()
            || self
                .exchange
                .as_ref()
                .is_some_and(|exchange| exchange.head_only);
        self.finish(if finished {
            Outcome::Finished
        } else {
            Outcome::ClientGone
        });
    }
}
