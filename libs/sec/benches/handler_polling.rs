use futures_buffered::{FuturesUnordered, FuturesUnorderedBounded};
use futures_lite::Stream;
use smallvec::SmallVec;
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::{Cell, RefCell},
    future::Future,
    hint::black_box,
    pin::Pin,
    sync::atomic::{AtomicUsize, Ordering},
    task::{Context, Poll, Waker},
    time::Instant,
};

struct CountingAllocator;
static ALLOCS: AtomicUsize = AtomicUsize::new(0);
static BYTES: AtomicUsize = AtomicUsize::new(0);

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

// SAFETY: Each operation forwards the original pointer and layout to System.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Ordering::Relaxed);
        BYTES.fetch_add(layout.size(), Ordering::Relaxed);
        // SAFETY: The allocation request is forwarded unchanged.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: The pointer and layout were supplied by the caller for System.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[derive(Default)]
struct Gate {
    ready: Cell<bool>,
    waker: RefCell<Option<Waker>>,
}

impl Gate {
    fn wake(&self) {
        self.ready.set(true);
        if let Some(waker) = self.waker.borrow_mut().take() {
            waker.wake();
        }
    }
}

struct Handler<'a> {
    gate: &'a Gate,
    polls: &'a Cell<usize>,
    finish: bool,
}

impl Future for Handler<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.polls.set(self.polls.get() + 1);
        if self.gate.ready.replace(false) && self.finish {
            return Poll::Ready(());
        }
        let mut registered = self.gate.waker.borrow_mut();
        if !registered
            .as_ref()
            .is_some_and(|old| old.will_wake(cx.waker()))
        {
            *registered = Some(cx.waker().clone());
        }
        Poll::Pending
    }
}

trait RunningHandlers<'a>: Stream<Item = ()> + Unpin {
    fn with_capacity(capacity: usize) -> Self;
    fn push(&mut self, handler: Handler<'a>);
}

struct Scan<'a>(SmallVec<[Handler<'a>; 2]>);

impl Stream for Scan<'_> {
    type Item = ();

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<()>> {
        for index in 0..self.0.len() {
            if Pin::new(&mut self.0[index]).poll(cx).is_ready() {
                self.0.swap_remove(index);
                return Poll::Ready(Some(()));
            }
        }
        if self.0.is_empty() {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    }
}

impl<'a> RunningHandlers<'a> for Scan<'a> {
    fn with_capacity(capacity: usize) -> Self {
        Self(SmallVec::with_capacity(capacity))
    }

    fn push(&mut self, handler: Handler<'a>) {
        self.0.push(handler);
    }
}

impl<'a> RunningHandlers<'a> for FuturesUnordered<Handler<'a>> {
    fn with_capacity(capacity: usize) -> Self {
        Self::with_capacity(capacity)
    }

    fn push(&mut self, handler: Handler<'a>) {
        FuturesUnordered::push(self, handler);
    }
}

impl<'a> RunningHandlers<'a> for FuturesUnorderedBounded<Handler<'a>> {
    fn with_capacity(capacity: usize) -> Self {
        Self::new(capacity)
    }

    fn push(&mut self, handler: Handler<'a>) {
        FuturesUnorderedBounded::push(self, handler);
    }
}

const SAMPLES: usize = 7;
const ITERATIONS: usize = 100_000;

fn measure<'a, S: RunningHandlers<'a>>(
    gates: &'a [Gate],
    polls: &'a Cell<usize>,
    finish: bool,
) -> (f64, f64, f64, f64) {
    let mut cx = Context::from_waker(Waker::noop());
    let width = gates.len();
    let mut samples = [(0.0_f64, 0.0, 0.0, 0.0); SAMPLES];
    for (time, allocs, bytes, per_poll) in &mut samples {
        polls.set(0);
        let before_allocations = ALLOCS.load(Ordering::Relaxed);
        let before_bytes = BYTES.load(Ordering::Relaxed);
        let start = Instant::now();

        if finish {
            for _ in 0..ITERATIONS {
                let mut running = S::with_capacity(width);
                for gate in gates {
                    gate.ready.set(true);
                    running.push(Handler {
                        gate,
                        polls,
                        finish,
                    });
                }
                let mut completed = 0;
                while let Poll::Ready(Some(())) = Pin::new(&mut running).poll_next(&mut cx) {
                    completed += 1;
                }
                assert_eq!(black_box(completed), width);
            }
        } else {
            let mut running = S::with_capacity(width);
            for gate in gates {
                gate.ready.set(false);
                running.push(Handler {
                    gate,
                    polls,
                    finish,
                });
            }
            assert!(Pin::new(&mut running).poll_next(&mut cx).is_pending());
            for tick in 0..ITERATIONS {
                gates[tick % width].wake();
                assert!(Pin::new(&mut running).poll_next(&mut cx).is_pending());
            }
        }
        *time = start.elapsed().as_secs_f64() * 1e9 / ITERATIONS as f64;
        *per_poll = polls.get() as f64 / ITERATIONS as f64;
        let divisor = if finish { ITERATIONS as f64 } else { 1.0 };
        *allocs = (ALLOCS.load(Ordering::Relaxed) - before_allocations) as f64 / divisor;
        *bytes = (BYTES.load(Ordering::Relaxed) - before_bytes) as f64 / divisor;
        for gate in gates {
            gate.waker.borrow_mut().take();
        }
    }
    samples.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
    samples[SAMPLES / 2]
}

fn main() {
    println!("Medians of {SAMPLES} runs of {ITERATIONS} operations");
    for finish in [true, false] {
        let workload = if finish { "ready burst" } else { "sparse wake" };
        for width in [2, 8, 32, 64] {
            let gates: Vec<_> = (0..width).map(|_| Gate::default()).collect();
            let polls = Cell::new(0);
            for (name, (time, allocs, bytes, count)) in [
                ("scan", measure::<Scan<'_>>(&gates, &polls, finish)),
                (
                    "growable",
                    measure::<FuturesUnordered<_>>(&gates, &polls, finish),
                ),
                (
                    "bounded",
                    measure::<FuturesUnorderedBounded<_>>(&gates, &polls, finish),
                ),
            ] {
                let allocation_scope = if finish { "per burst" } else { "per set" };
                println!(
                    "{workload}, {width}, {name}: {time:.1} ns/op, {count:.2} polls/op, {allocs:.0} allocs / {bytes:.0} B {allocation_scope}",
                );
            }
        }
    }
}
