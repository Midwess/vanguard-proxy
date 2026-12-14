use super::super::future_storage::{HandlerResult, HandlerUpdate, StoredFuture};
use super::executor::Running as Active;
use futures_buffered::{FuturesUnordered, FuturesUnorderedBounded};
use futures_lite::Stream;
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

/// Selects how the executor polls admitted handler futures.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HandlerPolling {
    /// Scans small groups and promotes wide suspended groups to bounded polling.
    #[default]
    Auto,
    /// Polls all running handlers when the dispatch wakes.
    Scan,
    /// Polls woken handlers using a growable set.
    Growable,
    /// Polls woken handlers using a reserved set with growable overflow.
    Bounded,
}

pub(super) const BUFFER_THRESHOLD: usize = 32;

pub(super) struct EmittingSet<'a> {
    running: BufferedSet<Emitting<'a>>,
    deferred: smallvec::SmallVec<[Active<'a>; 2]>,
}

enum BufferedSet<F> {
    Growable(FuturesUnordered<F>),
    Bounded {
        primary: FuturesUnorderedBounded<F>,
        overflow: FuturesUnordered<F>,
    },
}

impl<F: Future> BufferedSet<F> {
    fn is_empty(&self) -> bool {
        match self {
            Self::Growable(futures) => futures.is_empty(),
            Self::Bounded { primary, overflow } => primary.is_empty() && overflow.is_empty(),
        }
    }

    fn new(polling: HandlerPolling, capacity: usize) -> Self {
        match polling {
            HandlerPolling::Growable => Self::Growable(FuturesUnordered::with_capacity(capacity)),
            HandlerPolling::Auto | HandlerPolling::Bounded => Self::Bounded {
                primary: FuturesUnorderedBounded::new(capacity),
                overflow: FuturesUnordered::new(),
            },
            HandlerPolling::Scan => unreachable!("scan polling does not allocate a buffered set"),
        }
    }

    fn push(&mut self, work: F) {
        match self {
            Self::Growable(futures) => futures.push(work),
            Self::Bounded { primary, overflow } => {
                if let Err(work) = primary.try_push(work) {
                    overflow.push(work);
                }
            }
        }
    }

    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<F::Output>> {
        match self {
            Self::Growable(futures) => Pin::new(futures).poll_next(cx),
            Self::Bounded { primary, overflow } => {
                if let Poll::Ready(Some(outcome)) = Pin::new(&mut *primary).poll_next(cx) {
                    return Poll::Ready(Some(outcome));
                }
                match Pin::new(overflow).poll_next(cx) {
                    Poll::Ready(None) if !primary.is_empty() => Poll::Pending,
                    result => result,
                }
            }
        }
    }
}

pub(super) enum Outcome<'a> {
    Complete {
        invocation: usize,
        system: usize,
        yielded: Option<super::EventBlocks>,
        result: HandlerResult,
    },
    Yielded(Active<'a>, super::EventBlocks),
}

struct Emitting<'a> {
    active: Option<Active<'a>>,
}

impl<'a> Future for Emitting<'a> {
    type Output = Outcome<'a>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let job = self.active.as_mut().expect("buffered handler");
        match job.future.poll_handler(cx) {
            Poll::Ready(HandlerUpdate::Complete { result, yielded }) => {
                let job = self.active.take().expect("finished handler");
                Poll::Ready(Outcome::Complete {
                    invocation: job.invocation,
                    system: job.system,
                    yielded,
                    result,
                })
            }
            Poll::Ready(HandlerUpdate::Yielded(event)) => Poll::Ready(Outcome::Yielded(
                self.active.take().expect("yielding handler"),
                event,
            )),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<'a> EmittingSet<'a> {
    pub(super) fn new(polling: HandlerPolling, capacity: usize) -> Self {
        Self {
            running: BufferedSet::new(polling, capacity),
            deferred: smallvec::SmallVec::new(),
        }
    }

    fn push(&mut self, active: Active<'a>) {
        self.running.push(Emitting {
            active: Some(active),
        });
    }

    pub(super) fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Outcome<'a>>> {
        self.running.poll_next(cx)
    }

    /// Whether a handler is running rather than waiting to resume after emitting.
    pub(super) fn has_running(&self) -> bool {
        !self.running.is_empty()
    }

    pub(super) fn defer(&mut self, active: Active<'a>) {
        self.deferred.push(active);
    }

    /// Puts deferred handlers back into the set and reports whether there were any.
    pub(super) fn resume(&mut self, cx: &Context<'_>) -> bool {
        if self.deferred.is_empty() {
            return false;
        }
        while let Some(active) = self.deferred.pop() {
            self.push(active);
        }
        cx.waker().wake_by_ref();
        true
    }
}

struct Running<'a> {
    system: usize,
    future: StoredFuture<'a>,
}

impl Future for Running<'_> {
    type Output = (usize, HandlerResult);

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let system = self.system;
        Pin::new(&mut self.future)
            .poll(cx)
            .map(|result| (system, result))
    }
}

pub(super) struct StepSet<'a>(BufferedSet<Running<'a>>);

impl<'a> StepSet<'a> {
    pub(super) fn new(polling: HandlerPolling, capacity: usize) -> Self {
        Self(BufferedSet::new(polling, capacity))
    }

    pub(super) fn push(&mut self, system: usize, future: StoredFuture<'a>) {
        self.0.push(Running { system, future });
    }

    pub(super) fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<(usize, HandlerResult)>> {
        self.0.poll_next(cx)
    }
}
