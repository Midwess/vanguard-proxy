//! Owner-local scheduling of SEC dispatch futures.
use super::{MAX_ACTIVE, Ready};
use atomic_waker::AtomicWaker;
use futures_util::stream::{Stream, StreamExt as _};
use std::{
    collections::VecDeque,
    future::{Future, poll_fn},
    pin::Pin,
    sync::{Arc, Mutex, atomic::Ordering},
    task::{Context, Poll, Wake, Waker},
};

/// A completion queue that retains one pinned allocation across serial turns.
///
/// The first submission to an empty queue takes the reusable slot. Work
/// admitted while any dispatch is outstanding uses the FIFO of notified
/// slots until both drain. Thus a busy first slot cannot repeatedly run
/// ahead of a ready sibling. Each future owns its output and identity.
/// Dropping the queue cancels all outstanding work in place.
pub struct DispatchQueue<F: Future> {
    slot: Pin<Box<Option<F>>>,
    ready: Arc<Ready>,
    waker: Waker,
    concurrent: Option<Box<Concurrent<F>>>,
}

impl<F: Future> Default for DispatchQueue<F> {
    fn default() -> Self {
        let ready = Arc::new(Ready::default());
        Self {
            slot: Box::pin(None),
            waker: ready.waker(0),
            ready,
            concurrent: None,
        }
    }
}

impl<F: Future> DispatchQueue<F> {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        usize::from(self.slot.is_some()) + self.concurrent.as_ref().map_or(0, |q| q.len())
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Admit work without polling. Poll the stream to register for wakeups.
    pub fn push(&mut self, future: F) {
        if self.is_empty() {
            self.slot.as_mut().set(Some(future));
            // Only the owner installs a future and performs its first poll.
            self.ready.bits.store(1, Ordering::Relaxed);
        } else {
            self.push_concurrent(future);
        }
    }

    /// Preserve the normal ready order for a dispatch that may compete
    /// with later submissions, even when this is the first in a group.
    pub fn push_concurrent(&mut self, future: F) {
        self.concurrent
            .get_or_insert_with(Box::default)
            .push(future);
    }

    /// Wait for a pollable slot without invoking a handler. A caller can
    /// release topology access before polling even a just-woken future.
    pub async fn ready(&self) {
        poll_fn(|cx| {
            if self.slot.is_some() {
                self.ready.thread.register(cx.waker());
                if self.ready.bits.load(Ordering::Acquire) != 0 {
                    return Poll::Ready(());
                }
            }
            if let Some(queue) = &self.concurrent {
                queue.notifications.owner.register(cx.waker());
                if !queue.notifications.ready.lock().unwrap().fifo.is_empty() {
                    return Poll::Ready(());
                }
            }
            Poll::Pending
        })
        .await
    }

    /// Check once with the current executor waker. A pending dispatch
    /// remains pinned and can complete on a later stream poll.
    pub async fn poll_once(&mut self) -> Option<F::Output> {
        poll_fn(|cx| {
            Poll::Ready(match self.poll_next_unpin(cx) {
                Poll::Ready(completion) => completion,
                Poll::Pending => None,
            })
        })
        .await
    }
}

impl<F: Future> Stream for DispatchQueue<F> {
    type Item = F::Output;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let queue = self.get_mut();
        if let Some(future) = queue.slot.as_mut().as_pin_mut() {
            // Register before consuming TaskWake's release. A retained waker
            // can prompt another poll, but cannot carry an earlier result.
            queue.ready.thread.register(cx.waker());
            if queue.ready.bits.swap(0, Ordering::Acquire) != 0
                && let Poll::Ready(output) = future.poll(&mut Context::from_waker(&queue.waker))
            {
                queue.slot.as_mut().set(None);
                queue.ready.thread.take();
                return Poll::Ready(Some(output));
            }
        }
        if let Some(concurrent) = queue.concurrent.as_mut()
            && concurrent.len() != 0
        {
            let result = concurrent.poll_ready(cx);
            // Do not retain exceptional bursts across drained batches.
            if concurrent.len() == 0 && concurrent.slots.len() > MAX_ACTIVE {
                queue.concurrent = None;
            }
            return result.map(Some);
        }
        if queue.slot.is_some() {
            Poll::Pending
        } else {
            Poll::Ready(None)
        }
    }
}

/// Only the owner touches futures. Other threads can enqueue a slot index
/// but cannot access the future or publish a completion on its behalf.
struct Concurrent<F> {
    slots: Vec<Slot<F>>,
    free: Vec<usize>,
    notifications: Arc<Notifications>,
}

struct Slot<F> {
    future: Pin<Box<Option<F>>>,
    waker: Waker,
}

#[derive(Default)]
struct Notifications {
    ready: Mutex<ReadyQueue>,
    owner: AtomicWaker,
}

#[derive(Default)]
struct ReadyQueue {
    fifo: VecDeque<usize>,
    slots: Vec<Readiness>,
}

#[derive(PartialEq)]
enum Readiness {
    Vacant,
    Waiting,
    Queued,
}

struct SlotWake {
    notifications: Arc<Notifications>,
    index: usize,
}

impl Wake for SlotWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let mut ready = self.notifications.ready.lock().unwrap();
        if ready.slots[self.index] == Readiness::Waiting {
            ready.slots[self.index] = Readiness::Queued;
            ready.fifo.push_back(self.index);
            drop(ready);
            self.notifications.owner.wake();
        }
    }
}

impl<F> Default for Concurrent<F> {
    fn default() -> Self {
        Self {
            slots: Vec::new(),
            free: Vec::new(),
            notifications: Arc::default(),
        }
    }
}

impl<F: Future> Concurrent<F> {
    fn len(&self) -> usize {
        self.slots.len() - self.free.len()
    }

    fn push(&mut self, future: F) {
        let index = self.free.pop().unwrap_or_else(|| {
            let index = self.slots.len();
            self.slots.push(Slot {
                future: Box::pin(None),
                waker: Waker::from(Arc::new(SlotWake {
                    notifications: self.notifications.clone(),
                    index,
                })),
            });
            index
        });
        self.slots[index].future.as_mut().set(Some(future));
        let mut ready = self.notifications.ready.lock().unwrap();
        if index == ready.slots.len() {
            ready.slots.push(Readiness::Queued);
        } else {
            ready.slots[index] = Readiness::Queued;
        }
        ready.fifo.push_back(index);
    }

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<F::Output> {
        self.notifications.owner.register(cx.waker());
        // Only poll the notifications present on entry. A self-wake joins
        // the tail for the next turn. Never poll or drop under the lock.
        let budget = self.notifications.ready.lock().unwrap().fifo.len();
        for _ in 0..budget {
            let index = {
                let mut ready = self.notifications.ready.lock().unwrap();
                let index = ready.fifo.pop_front().unwrap();
                ready.slots[index] = Readiness::Waiting;
                index
            };
            let slot = &mut self.slots[index];
            let future = slot.future.as_mut().as_pin_mut().unwrap();
            if let Poll::Ready(output) = future.poll(&mut Context::from_waker(&slot.waker)) {
                {
                    let mut ready = self.notifications.ready.lock().unwrap();
                    // A wake racing completion must not reserve a place
                    // ahead of a sibling for the next use of this slot.
                    if ready.slots[index] == Readiness::Queued {
                        ready.fifo.retain(|&id| id != index);
                    }
                    ready.slots[index] = Readiness::Vacant;
                }
                slot.future.as_mut().set(None);
                self.free.push(index);
                self.notifications.owner.take();
                return Poll::Ready(output);
            }
        }
        Poll::Pending
    }
}

impl<F> Drop for Concurrent<F> {
    fn drop(&mut self) {
        self.notifications.owner.take();
    }
}

impl<F: Future> Drop for DispatchQueue<F> {
    fn drop(&mut self) {
        self.ready.thread.take();
    }
}
