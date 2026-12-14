use super::system_schedule::EventSchedule;
use smallvec::SmallVec;
use std::{
    any::Any,
    cell::RefCell,
    future::{Future, poll_fn},
    task::Poll,
};

pub(in crate::orchestrator) type EventBlocks = SmallVec<[usize; 1]>;

#[derive(Clone, Copy)]
pub(in crate::orchestrator) struct EventMatcher<'a>(&'a [EventSchedule]);

impl<'a> EventMatcher<'a> {
    pub(super) fn new(blocks: &'a [EventSchedule]) -> Self {
        Self(blocks)
    }

    pub(in crate::orchestrator) fn matching_blocks(&self, event: &dyn Any) -> Option<EventBlocks> {
        let mut blocks = EventBlocks::new();
        for (index, block) in self.0.iter().enumerate() {
            if (block.matches)(event) {
                blocks.push(index);
            }
        }
        (!blocks.is_empty()).then_some(blocks)
    }
}

struct StreamPoll {
    stream: *const (),
    item: RefCell<Option<EventBlocks>>,
}

scoped_tls::scoped_thread_local!(static STREAM_POLL: StreamPoll);

pub(in crate::orchestrator) fn poll_stream_item<T>(
    stream: *const (),
    poll: impl FnOnce() -> T,
) -> (T, Option<EventBlocks>) {
    let scope = StreamPoll {
        stream,
        item: RefCell::new(None),
    };
    let result = STREAM_POLL.set(&scope, poll);
    (result, scope.item.into_inner())
}

#[doc(hidden)]
#[derive(Clone, Copy)]
pub struct StreamEmitter<'a> {
    matcher: EventMatcher<'a>,
    stream: *const (),
}

impl<'a> StreamEmitter<'a> {
    pub(in crate::orchestrator) fn new(matcher: EventMatcher<'a>) -> Self {
        Self {
            matcher,
            stream: STREAM_POLL.with(|scope| scope.stream),
        }
    }

    pub fn emit(&self, event: impl Any) -> impl Future<Output = ()> + '_ {
        let mut blocks = self.matcher.matching_blocks(&event);
        let stream = self.stream;
        poll_fn(move |_| {
            if blocks.is_none() {
                return Poll::Ready(());
            }
            STREAM_POLL.with(|scope| {
                assert_eq!(
                    scope.stream, stream,
                    "yield_event! belongs to the currently polled stream"
                );
                let mut item = scope.item.borrow_mut();
                if item.is_none() {
                    *item = blocks.take();
                }
            });
            Poll::Pending
        })
    }
}
