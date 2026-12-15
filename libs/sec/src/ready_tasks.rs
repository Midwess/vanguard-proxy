// Adapted from Compallm SEC's uring_pool/worker.rs (9b9c92f8).
// Copyright 2026 The Compallm Contributors. Modified for Osant.
// SPDX-License-Identifier: Elastic-2.0; see crates/sec/LICENSE.

mod dispatch_queue;
pub use dispatch_queue::DispatchQueue;

use async_channel::{Receiver, Sender, TryRecvError};
use atomic_waker::AtomicWaker;
use std::{
    future::{Future, poll_fn},
    pin::{Pin, pin},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
};

pub(super) const MAX_ACTIVE: usize = u64::BITS as usize;
const ADMISSIONS_PER_POLL: usize = 16;

struct ReadyTasks<F> {
    slots: Vec<TaskSlot<F>>,
    free: Vec<usize>,
    ready: Arc<Ready>,
}

struct TaskSlot<F> {
    future: Option<Pin<Box<F>>>,
    waker: Waker,
    active: bool,
}

#[derive(Default)]
struct Ready {
    bits: AtomicU64,
    thread: AtomicWaker,
}

struct TaskWake {
    ready: Arc<Ready>,
    bit: u64,
}

impl Ready {
    fn waker(self: &Arc<Self>, index: usize) -> Waker {
        Waker::from(Arc::new(TaskWake {
            ready: Arc::clone(self),
            bit: 1 << index,
        }))
    }
}

impl Wake for TaskWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        // Publish readiness to the acquire swap on the owning runtime thread.
        if self.ready.bits.fetch_or(self.bit, Ordering::Release) & self.bit == 0 {
            self.ready.thread.wake();
        }
    }
}

pub(super) async fn drive<J, F: Future<Output = ()>>(
    jobs: Receiver<J>,
    shutdown: Sender<J>,
    capacity: usize,
    start: impl Fn(J) -> F,
) {
    let mut tasks = ReadyTasks::new(capacity);
    let mut receive = pin!(jobs.recv());
    let mut waiting = false;
    tokio::select! {
        biased;
        _ = shutdown.closed() => {},
        _ = poll_fn(|cx| {
            tasks.ready.thread.register(cx.waker());
            tasks.poll_ready();

            for _ in 0..ADMISSIONS_PER_POLL {
                if tasks.free.is_empty() {
                    return Poll::Pending;
                }
                let queued = if waiting {
                    None
                } else {
                    match jobs.try_recv() {
                        Ok(job) => Some(job),
                        Err(TryRecvError::Closed) => return Poll::Ready(()),
                        Err(TryRecvError::Empty) => None,
                    }
                };
                let job = match queued {
                    Some(job) => job,
                    None => match receive.as_mut().poll(cx) {
                        Poll::Ready(Ok(job)) => {
                            waiting = false;
                            receive.set(jobs.recv());
                            job
                        }
                        Poll::Ready(Err(_)) => return Poll::Ready(()),
                        Poll::Pending => {
                            waiting = true;
                            return Poll::Pending;
                        }
                    },
                };
                tasks.admit(start(job));
            }
            if !tasks.free.is_empty() {
                cx.waker().wake_by_ref();
            }
            Poll::Pending
        }) => {},
    }
}

impl<F: Future<Output = ()>> ReadyTasks<F> {
    fn new(capacity: usize) -> Self {
        let ready = Arc::new(Ready::default());
        let slots = (0..capacity)
            .map(|index| TaskSlot {
                future: None,
                waker: ready.waker(index),
                active: false,
            })
            .collect();
        Self {
            slots,
            free: (0..capacity).rev().collect(),
            ready,
        }
    }

    fn admit(&mut self, future: F) {
        let index = self.free.pop().expect("free task slot");
        let slot = &mut self.slots[index];
        if let Some(pinned) = &mut slot.future {
            pinned.as_mut().set(future);
        } else {
            slot.future = Some(Box::pin(future));
        }
        slot.active = true;
        self.poll_slot(index);
    }

    fn poll_ready(&mut self) {
        let mut bits = self.ready.bits.swap(0, Ordering::Acquire);
        while bits != 0 {
            let index = bits.trailing_zeros() as usize;
            bits &= bits - 1;
            self.poll_slot(index);
        }
    }

    fn poll_slot(&mut self, index: usize) {
        // A late wake for a reused slot can only cause a spurious poll. Each
        // future still owns its own process and reply; no wake carries a result.
        let slot = &mut self.slots[index];
        if slot.active
            && slot
                .future
                .as_mut()
                .expect("live task future")
                .as_mut()
                .poll(&mut Context::from_waker(&slot.waker))
                .is_ready()
        {
            slot.active = false;
            self.free.push(index);
        }
    }
}

impl<F> Drop for ReadyTasks<F> {
    fn drop(&mut self) {
        self.ready.thread.take();
    }
}
