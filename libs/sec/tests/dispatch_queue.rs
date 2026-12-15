//! SEC owner scheduling. As in gVisor task_block.go, readiness is
//! checked before sleeping, and notifications never carry the reply.
use futures_lite::future::block_on;
use futures_util::StreamExt;
use sec::orchestrator::DispatchQueue;
use std::{
    cell::Cell,
    future::Future,
    marker::PhantomPinned,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU32, Ordering},
    },
    task::{Context, Poll, Waker},
};

#[derive(Default)]
struct Gate {
    result: AtomicU32,
    waker: Mutex<Option<Waker>>,
}

impl Gate {
    fn send(&self, result: u32) {
        self.result.store(result, Ordering::Release);
        if let Some(waker) = self.waker.lock().unwrap().take() {
            waker.wake();
        }
    }
}

struct Call<'a> {
    id: u32,
    gate: Arc<Gate>,
    drops: &'a Cell<usize>,
    address: Cell<*const Self>,
    _pin: PhantomPinned,
}

impl<'a> Call<'a> {
    fn new(id: u32, gate: &Arc<Gate>, drops: &'a Cell<usize>) -> Self {
        Self {
            id,
            gate: gate.clone(),
            drops,
            address: Cell::new(std::ptr::null()),
            _pin: PhantomPinned,
        }
    }
}

impl Future for Call<'_> {
    type Output = (u32, u32);

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let current = self.as_ref().get_ref() as *const Self;
        let before = self.address.replace(current);
        assert!(before.is_null() || before == current);
        *self.gate.waker.lock().unwrap() = Some(cx.waker().clone());
        match self.gate.result.load(Ordering::Acquire) {
            0 => Poll::Pending,
            value => Poll::Ready((self.id, value)),
        }
    }
}

impl Drop for Call<'_> {
    fn drop(&mut self) {
        self.drops.set(self.drops.get() + 1);
    }
}

#[test]
fn stale_wakes_never_complete_a_reused_slot_and_cancellation_drops_in_place() {
    block_on(async {
        let drops = Cell::new(0);
        let mut queue = DispatchQueue::new();
        let old = Arc::new(Gate::default());
        queue.push(Call::new(1, &old, &drops));
        assert_eq!(queue.poll_once().await, None);
        let stale = old.waker.lock().unwrap().clone().unwrap();
        old.send(11);
        assert_eq!(queue.next().await, Some((1, 11)));
        assert_eq!(drops.get(), 1);
        let current = Arc::new(Gate::default());
        queue.push(Call::new(2, &current, &drops));
        assert_eq!(queue.poll_once().await, None);
        stale.wake_by_ref();
        assert_eq!(queue.poll_once().await, None);
        assert_eq!(drops.get(), 1);
        let sibling = Arc::new(Gate::default());
        queue.push(Call::new(3, &sibling, &drops));
        assert_eq!(queue.poll_once().await, None);
        std::thread::scope(|scope| {
            scope.spawn(|| sibling.send(33));
        });
        assert_eq!(queue.next().await, Some((3, 33)));
        assert_eq!(drops.get(), 2);
        current.send(22);
        assert_eq!(queue.next().await, Some((2, 22)));
        assert_eq!(drops.get(), 3);
        assert!(queue.is_empty());

        let held = Arc::new(Gate::default());
        for id in 4..=11 {
            queue.push(Call::new(id, &held, &drops));
        }
        assert_eq!(queue.len(), 8);
        assert_eq!(queue.poll_once().await, None);
        drop(queue);
        assert_eq!(drops.get(), 11);
        stale.wake();
        held.send(44);
        assert_eq!(drops.get(), 11);
    });
}

#[test]
fn a_self_waking_handler_yields_to_a_ready_sibling() {
    block_on(async {
        let polls = Cell::new(0);
        let mut queue = DispatchQueue::new();
        let count = &polls;
        let work = |id| {
            std::future::poll_fn(move |cx| {
                if id == 1 {
                    count.set(count.get() + 1);
                    cx.waker().wake_by_ref();
                    Poll::Pending
                } else {
                    Poll::Ready(id)
                }
            })
        };
        queue.push(work(1));
        assert_eq!(queue.poll_once().await, None);
        assert_eq!(polls.get(), 1);
        for id in 2..=65 {
            queue.push(work(id));
            assert_eq!(queue.poll_once().await, Some(id));
            assert_eq!(polls.get(), id);
        }
    });
}

#[test]
fn a_cold_slot_is_not_polled_for_other_completions() {
    block_on(async {
        let polls = Cell::new(0);
        let mut queue = DispatchQueue::new();
        let count = &polls;
        let work = |id| {
            std::future::poll_fn(move |_| {
                if id == 0 {
                    count.set(count.get() + 1);
                    Poll::Pending
                } else {
                    Poll::Ready(id)
                }
            })
        };
        queue.push(work(0));
        for id in 1..=64 {
            queue.push_concurrent(work(id));
            assert_eq!(queue.next().await, Some(id));
        }
        assert_eq!(polls.get(), 1);
    });
}

#[test]
fn concurrent_admission_preserves_wake_order() {
    block_on(async {
        let drops = Cell::new(0);
        let mut queue = DispatchQueue::new();
        let first = Arc::new(Gate::default());
        let second = Arc::new(Gate::default());
        queue.push_concurrent(Call::new(1, &first, &drops));
        queue.push(Call::new(2, &second, &drops));
        assert_eq!(queue.poll_once().await, None);
        second.send(20);
        first.send(10);
        assert_eq!(queue.next().await, Some((2, 20)));
        assert_eq!(queue.next().await, Some((1, 10)));
        assert!(queue.is_empty());
    });
}

#[test]
fn concurrent_reuse_retires_late_wakes_and_preserves_reply_ownership() {
    block_on(async {
        let drops = Cell::new(0);
        let mut queue = DispatchQueue::new();
        let first = Arc::new(Gate::default());
        let second = Arc::new(Gate::default());
        queue.push_concurrent(Call::new(1, &first, &drops));
        queue.push_concurrent(Call::new(2, &second, &drops));
        assert_eq!(queue.poll_once().await, None);
        let stale = first.waker.lock().unwrap().clone().unwrap();
        first.send(11);
        assert_eq!(queue.next().await, Some((1, 11)));
        stale.wake_by_ref();
        second.send(22);
        let third = Arc::new(Gate::default());
        queue.push_concurrent(Call::new(3, &third, &drops));
        assert_eq!(queue.next().await, Some((2, 22)));
        assert_eq!(queue.poll_once().await, None);
        stale.wake_by_ref();
        assert_eq!(queue.poll_once().await, None);
        std::thread::scope(|scope| {
            scope.spawn(|| third.send(33));
            assert_eq!(block_on(queue.next()), Some((3, 33)));
        });
        assert_eq!(drops.get(), 3);
        assert!(queue.is_empty());
        drop(queue);
        stale.wake();
    });
}

#[test]
fn concurrent_self_wakes_are_coalesced_and_yield_to_ready_siblings() {
    block_on(async {
        let polls = Cell::new(0);
        let mut queue = DispatchQueue::new();
        let count = &polls;
        let work = |id| {
            std::future::poll_fn(move |cx| {
                for _ in 0..8 {
                    cx.waker().wake_by_ref();
                }
                if id == 0 {
                    count.set(count.get() + 1);
                    Poll::Pending
                } else {
                    Poll::Ready(id)
                }
            })
        };
        queue.push_concurrent(work(0));
        assert_eq!(queue.poll_once().await, None);
        assert_eq!(polls.get(), 1);
        for n in 1..=32 {
            queue.push_concurrent(work(n));
            assert_eq!(queue.poll_once().await, Some(n));
            assert_eq!(polls.get(), n + 1);
        }
    });
}

#[test]
fn growing_the_queue_keeps_sleepers_pinned_and_cancels_once() {
    block_on(async {
        let drops = Cell::new(0);
        let mut queue = DispatchQueue::new();
        let sleeper = Arc::new(Gate::default());
        queue.push_concurrent(Call::new(0, &sleeper, &drops));
        assert_eq!(queue.poll_once().await, None);
        for id in 1..=80 {
            let gate = Arc::new(Gate::default());
            gate.send(id);
            queue.push_concurrent(Call::new(id, &gate, &drops));
        }
        sleeper.send(9);
        for id in 1..=80 {
            assert_eq!(queue.next().await, Some((id, id)));
        }
        assert_eq!(queue.next().await, Some((0, 9)));
        assert!(queue.is_empty());
        let held = Arc::new(Gate::default());
        queue.push_concurrent(Call::new(81, &held, &drops));
        assert_eq!(queue.poll_once().await, None);
        drop(queue);
        held.send(42);
        assert_eq!(drops.get(), 82);
    });
}

#[test]
fn readiness_wait_never_polls_or_migrates_a_handler() {
    let polls = Cell::new(0);
    let thread = std::thread::current().id();
    let mut queue = DispatchQueue::new();
    let call = || {
        std::future::poll_fn(|cx| {
            assert_eq!(thread, std::thread::current().id());
            let count = polls.get();
            polls.set(count + 1);
            if count == 0 {
                let wake = cx.waker().clone();
                std::thread::spawn(move || wake.wake()).join().unwrap();
                Poll::Pending
            } else {
                Poll::Ready(count)
            }
        })
    };
    block_on(async {
        queue.push(call());
        queue.ready().await;
        assert_eq!(polls.get(), 0);
        assert_eq!(queue.poll_once().await, None);
        queue.ready().await;
        assert_eq!(polls.get(), 1);
        queue.push_concurrent(call());
        assert_eq!(queue.poll_once().await, Some(1));
        queue.ready().await;
        assert_eq!(polls.get(), 2);
        assert_eq!(queue.poll_once().await, Some(2));
        assert!(queue.is_empty());
    });
}
