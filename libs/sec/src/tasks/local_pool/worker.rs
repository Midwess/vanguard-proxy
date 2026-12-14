use super::job::LocalJob;
use async_channel::{Receiver, Sender, TryRecvError};
use futures_lite::future;
use futures_util::task::AtomicWaker;
use std::{
    future::{Future, poll_fn},
    io,
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
};

const ADMISSIONS_PER_POLL: usize = 16;
const WORD_BITS: usize = usize::BITS as usize;
/// Jobs a woken chain may run back to back before the scan resumes.
const NEXT_BUDGET: usize = 3;
const NONE: usize = usize::MAX;

pub(super) struct Worker {
    slots: Vec<Slot>,
    free: Vec<usize>,
    ready: Arc<Ready>,
    /// The ready word each scan starts from. It rotates so that no range of slots
    /// is always served first.
    cursor: usize,
}

struct Slot {
    future: Option<LocalJob>,
    waker: Waker,
    active: bool,
}

struct Ready {
    words: Vec<AtomicUsize>,
    worker: AtomicWaker,
    /// The slot being polled, or [`NONE`].
    polling: AtomicUsize,
    /// A slot that the polled job woke, which runs next while its data is in cache.
    next: AtomicUsize,
}

struct SlotWake {
    ready: Arc<Ready>,
    index: usize,
}

impl Wake for SlotWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let word = self.index / WORD_BITS;
        let bit = 1 << (self.index % WORD_BITS);
        if self.ready.words[word].fetch_or(bit, Ordering::Release) & bit == 0 {
            // A job that wakes itself waits for the next scan, so it cannot starve others.
            let polling = self.ready.polling.load(Ordering::Relaxed);
            if polling != NONE && polling != self.index {
                self.ready.next.store(self.index, Ordering::Relaxed);
            }
            self.ready.worker.wake();
        }
    }
}

impl Worker {
    pub(super) fn new(capacity: usize) -> io::Result<Self> {
        let mut words = Vec::new();
        let word_count = capacity.div_ceil(WORD_BITS);
        words
            .try_reserve_exact(word_count)
            .map_err(io::Error::other)?;
        words.resize_with(word_count, || AtomicUsize::new(0));

        let ready = Arc::new(Ready {
            words,
            worker: AtomicWaker::new(),
            polling: AtomicUsize::new(NONE),
            next: AtomicUsize::new(NONE),
        });
        let mut slots = Vec::new();
        slots
            .try_reserve_exact(capacity)
            .map_err(io::Error::other)?;
        let mut free = Vec::new();
        free.try_reserve_exact(capacity).map_err(io::Error::other)?;
        free.extend((0..capacity).rev());
        for index in 0..capacity {
            slots.push(Slot {
                future: None,
                waker: Waker::from(Arc::new(SlotWake {
                    ready: Arc::clone(&ready),
                    index,
                })),
                active: false,
            });
        }
        Ok(Self {
            slots,
            free,
            ready,
            cursor: 0,
        })
    }

    pub(super) async fn run<J>(
        mut self,
        jobs: Receiver<J>,
        shutdown: &Sender<J>,
        mut start: impl FnMut(J, Option<LocalJob>) -> LocalJob,
    ) {
        let mut receive = pin!(jobs.recv());
        let mut waiting = false;
        future::or(
            shutdown.closed(),
            poll_fn(|cx| {
                self.ready.worker.register(cx.waker());
                self.poll_ready();

                for _ in 0..ADMISSIONS_PER_POLL {
                    if self.free.is_empty() {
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
                    let index = self.free.pop().expect("worker has capacity");
                    let slot = &mut self.slots[index];
                    slot.future = Some(start(job, slot.future.take()));
                    slot.active = true;
                    self.poll_chain(index);
                }
                if !self.free.is_empty() {
                    cx.waker().wake_by_ref();
                }
                Poll::Pending
            }),
        )
        .await;
    }

    fn poll_ready(&mut self) {
        let words = self.ready.words.len();
        for offset in 0..words {
            let word = (self.cursor + offset) % words;
            let mut bits = self.ready.words[word].swap(0, Ordering::Acquire);
            while bits != 0 {
                let index = word * WORD_BITS + bits.trailing_zeros() as usize;
                bits &= bits - 1;
                self.poll_chain(index);
            }
        }
        self.cursor = (self.cursor + 1) % words.max(1);
    }

    /// Polls a job, then up to [`NEXT_BUDGET`] jobs it woke in turn.
    fn poll_chain(&mut self, mut index: usize) {
        let mut budget = NEXT_BUDGET;
        loop {
            self.ready.polling.store(index, Ordering::Relaxed);
            self.poll_slot(index);
            self.ready.polling.store(NONE, Ordering::Relaxed);
            let next = self.ready.next.swap(NONE, Ordering::Relaxed);
            // Past the budget, the woken job keeps its ready bit and waits for the scan.
            if next == NONE || budget == 0 {
                return;
            }
            budget -= 1;
            // Claim the woken job's ready bit so the scan does not poll it again.
            let bit = 1 << (next % WORD_BITS);
            if self.ready.words[next / WORD_BITS].fetch_and(!bit, Ordering::Acquire) & bit == 0 {
                return;
            }
            index = next;
        }
    }

    fn poll_slot(&mut self, index: usize) {
        let slot = &mut self.slots[index];
        if slot.active
            && slot
                .future
                .as_mut()
                .expect("active slot contains a future")
                .poll(&mut Context::from_waker(&slot.waker))
                .is_ready()
        {
            slot.active = false;
            self.free.push(index);
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.ready.worker.take();
    }
}
