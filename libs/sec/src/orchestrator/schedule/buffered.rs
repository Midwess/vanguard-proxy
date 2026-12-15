// Adapted from Compallm SEC (9b9c92f8). Copyright 2026 The Compallm Contributors.
// Modified for Osant: yielded events removed. SPDX-License-Identifier: Elastic-2.0.

use super::super::future_storage::{HandlerResult, StoredFuture};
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

pub(super) struct EmittingSet<'a>(BufferedSet<Active<'a>>);

enum BufferedSet<F> {
    Growable(FuturesUnordered<F>),
    Bounded {
        primary: FuturesUnorderedBounded<F>,
        overflow: FuturesUnordered<F>,
    },
}

impl<F: Future> BufferedSet<F> {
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

impl<'a> EmittingSet<'a> {
    pub(super) fn new(polling: HandlerPolling, capacity: usize) -> Self {
        Self(BufferedSet::new(polling, capacity))
    }

    pub(super) fn push(&mut self, active: Active<'a>) {
        self.0.push(active);
    }

    pub(super) fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<(usize, usize, HandlerResult)>> {
        self.0.poll_next(cx)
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
