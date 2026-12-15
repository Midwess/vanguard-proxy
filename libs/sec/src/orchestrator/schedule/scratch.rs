// Adapted from Compallm SEC (9b9c92f8). Copyright 2026 The Compallm Contributors.
// Modified for Osant: yielded events removed. SPDX-License-Identifier: Elastic-2.0.

use super::{
    events::EventBlocks,
    executor::{Invocations, Running},
    system_schedule::SystemBits,
    wake_set::WakeSet,
};
use smallvec::{Array, SmallVec};
use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    mem,
    ops::{Deref, DerefMut},
};

/// Idle values a pool keeps once no dispatch is using it.
const IDLE_LIMIT: usize = 32;

/// The pools of one orchestrator, used by dispatches on its thread.
#[derive(Default)]
pub(super) struct Pools {
    pub(super) scratch: Pool<Scratch>,
    pub(super) wake_sets: Pool<WakeSet>,
}

/// Values that dispatches on one thread borrow and return.
///
/// Keeping them outside the dispatch future makes that future smaller, and reusing
/// them means wide schedules stop allocating once warm.
///
/// While any dispatch holds a lease, returned values stay in the pool, so a worker
/// with hundreds of suspended dispatches reuses its peak working set instead of
/// allocating for each one. When the last lease returns, the pool trims itself to
/// [`IDLE_LIMIT`] values, which releases the memory of a burst once it has passed.
pub(super) struct Pool<T> {
    /// Boxed, so a lease keeps each in-flight dispatch future one pointer wide.
    idle: RefCell<Vec<Box<T>>>,
    leased: Cell<usize>,
}

impl<T> Default for Pool<T> {
    fn default() -> Self {
        Self {
            idle: RefCell::default(),
            leased: Cell::new(0),
        }
    }
}

/// Buffers of the emitting executor.
#[derive(Default)]
pub(super) struct Scratch {
    pub(super) invocations: Invocations,
    pub(super) backlog: VecDeque<EventBlocks>,
    pub(super) handlers: Vec<Running<'static>>,
    pub(super) counts: Vec<usize>,
    pub(super) running: SystemBits,
    pub(super) released: SystemBits,
}

impl<T: Default> Pool<T> {
    pub(super) fn lease(&self) -> Lease<'_, T> {
        let value = self.idle.borrow_mut().pop().unwrap_or_default();
        self.leased.set(self.leased.get() + 1);
        Lease {
            pool: self,
            value: Some(value),
        }
    }
}

/// Returns its value to the pool when the dispatch finishes or is dropped.
pub(super) struct Lease<'p, T> {
    pool: &'p Pool<T>,
    value: Option<Box<T>>,
}

impl<T> Deref for Lease<'_, T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.value.as_deref().expect("leased value")
    }
}

impl<T> DerefMut for Lease<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        self.value.as_deref_mut().expect("leased value")
    }
}

impl<T> Drop for Lease<'_, T> {
    fn drop(&mut self) {
        let leased = self.pool.leased.get() - 1;
        self.pool.leased.set(leased);
        let mut idle = self.pool.idle.borrow_mut();
        if let Some(value) = self.value.take() {
            idle.push(value);
        }
        if leased == 0 && idle.len() > IDLE_LIMIT {
            idle.truncate(IDLE_LIMIT);
            idle.shrink_to_fit();
        }
    }
}

/// Moves a stored buffer's heap storage into a vector whose elements may borrow
/// the current dispatch. The stored vector is always empty.
pub(super) fn lend<Stored, A: Array>(home: &mut Vec<Stored>) -> SmallVec<A> {
    SmallVec::from_vec(reuse(mem::take(home)))
}

/// Empties a lent vector and keeps its heap storage for the next dispatch.
pub(super) fn give_back<Stored, A: Array>(home: &mut Vec<Stored>, mut items: SmallVec<A>) {
    items.clear();
    *home = reuse(items.into_vec());
}

/// Empties a vector and moves its allocation to another element type.
///
/// The element types differ only in lifetimes, so they share a layout and the
/// standard library collects in place without allocating.
fn reuse<T, U>(mut items: Vec<T>) -> Vec<U> {
    items.clear();
    items
        .into_iter()
        .map(|_| unreachable!("the vector was cleared"))
        .collect()
}
