// Adapted from Compallm SEC (9b9c92f8). Copyright 2026 The Compallm Contributors.
// Modified for Osant: yielded events removed. SPDX-License-Identifier: Elastic-2.0.

use futures_util::task::AtomicWaker;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Wake, Waker},
};

const WORD_BITS: usize = usize::BITS as usize;

/// Wakers that record which handlers of a wide group were woken, so the group
/// polls only those.
///
/// The set lives in the orchestrator's scratch pool and is reused by later groups,
/// so switching a wide group to selective polling allocates nothing once warm.
#[derive(Default)]
pub(super) struct WakeSet {
    ready: Option<Arc<Ready>>,
    wakers: Vec<Waker>,
}

struct Ready {
    words: Box<[AtomicUsize]>,
    group: AtomicWaker,
}

struct HandlerWake {
    ready: Arc<Ready>,
    index: usize,
}

impl Wake for HandlerWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let bit = 1 << (self.index % WORD_BITS);
        if self.ready.words[self.index / WORD_BITS].fetch_or(bit, Ordering::Release) & bit == 0 {
            self.ready.group.wake();
        }
    }
}

impl WakeSet {
    /// Provides wakers for `len` handlers and forgets wakes from an earlier group.
    ///
    /// A handler of an earlier group that kept a waker can still set a bit; the
    /// group then polls that slot once more, which futures tolerate.
    pub(super) fn prepare(&mut self, len: usize) {
        if self.wakers.len() < len {
            let ready = Arc::new(Ready {
                words: (0..len.div_ceil(WORD_BITS))
                    .map(|_| AtomicUsize::new(0))
                    .collect(),
                group: AtomicWaker::new(),
            });
            self.wakers = (0..len)
                .map(|index| {
                    Waker::from(Arc::new(HandlerWake {
                        ready: Arc::clone(&ready),
                        index,
                    }))
                })
                .collect();
            self.ready = Some(ready);
        } else if let Some(ready) = &self.ready {
            for word in &ready.words {
                word.store(0, Ordering::Relaxed);
            }
        }
    }

    fn ready(&self) -> &Ready {
        self.ready.as_deref().expect("prepared wake set")
    }

    /// Wakes `waker` when any handler of the group is woken.
    pub(super) fn register(&self, waker: &Waker) {
        self.ready().group.register(waker);
    }

    pub(super) fn waker(&self, index: usize) -> &Waker {
        &self.wakers[index]
    }

    /// Marks a handler for polling without a wake, such as when it joins the set.
    pub(super) fn mark(&self, index: usize) {
        self.ready().words[index / WORD_BITS].fetch_or(1 << (index % WORD_BITS), Ordering::Relaxed);
    }

    /// Takes the indices of woken handlers. Wakes during the iteration may be
    /// reported now or by the next call.
    pub(super) fn woken(&self) -> impl Iterator<Item = usize> + '_ {
        let ready = self.ready();
        (0..ready.words.len()).flat_map(move |word| {
            let mut bits = ready.words[word].swap(0, Ordering::Acquire);
            std::iter::from_fn(move || {
                if bits == 0 {
                    return None;
                }
                let index = word * WORD_BITS + bits.trailing_zeros() as usize;
                bits &= bits - 1;
                Some(index)
            })
        })
    }
}
