use crate::pipeline::{
    RequestPipeline,
    exchange::{Outcome, ResponseHead, Termination},
};
use hyper::{
    StatusCode,
    body::{Body, Frame, SizeHint},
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
    /// Whether a response head has been handed to Hyper.
    responded: bool,
}

impl OpenExchange {
    pub fn new(pipeline: Rc<RequestPipeline>, components: Components, head_only: bool) -> Self {
        Self {
            pipeline,
            components: Some(components),
            head_only,
            responded: false,
        }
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

impl Drop for OpenExchange {
    fn drop(&mut self) {
        self.finish(Outcome::ClientGone);
    }
}

/// The outermost response body. Passes frames through unchanged and ends the exchange
/// exactly once: when the body ends, fails, or is dropped by Hyper.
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
        let frame = Pin::new(&mut this.inner).poll_frame(cx);
        match &frame {
            Poll::Ready(None) => this.exchange.finish(Outcome::Finished),
            Poll::Ready(Some(Err(_))) => this.exchange.finish(Outcome::UpstreamError),
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(trailers) = frame.trailers_ref() {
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
