// Adapted from Compallm SEC (9b9c92f8). Copyright 2026 The Compallm Contributors.
// Modified for Osant: yielded events removed. SPDX-License-Identifier: Elastic-2.0.

use super::super::system::{Access, System};
use smallvec::{SmallVec, smallvec};
use std::{any::Any, ops::Range};

#[derive(Default)]
pub struct SystemSchedule {
    pub(super) systems: Vec<Box<dyn System>>,
    pub(super) events: Vec<EventSchedule>,
    access: Vec<Vec<Access>>,
    pub(super) conflicts: Vec<SystemBits>,
    pub(super) widest_step: usize,
}

type EventMatcher = Box<dyn Fn(&dyn Any) -> bool>;

pub(in crate::orchestrator) struct EventSchedule {
    pub(super) matches: EventMatcher,
    pub(super) steps: Vec<Range<usize>>,
    pub(super) can_emit: bool,
}

impl SystemSchedule {
    pub(super) fn push(&mut self, system: Box<dyn System>, access: Vec<Access>) {
        self.systems.push(system);
        self.access.push(access);
    }

    pub(super) fn compile_conflicts(&mut self) {
        let access = std::mem::take(&mut self.access);
        self.conflicts = conflict_sets(&access, |a, b| {
            a.iter()
                .any(|&left| b.iter().any(|&right| left.conflicts(right)))
        });
        self.widest_step = self
            .events
            .iter()
            .flat_map(|event| &event.steps)
            .map(Range::len)
            .max()
            .unwrap_or(0);
    }
}

/// Local and threaded schedules use the same symmetric conflict matrix.
/// Include the diagonal so that follow-up events cannot reenter a writer.
pub(super) fn conflict_sets<T>(
    systems: &[T],
    conflicts: impl Fn(&T, &T) -> bool,
) -> Vec<SystemBits> {
    let mut sets = vec![SystemBits::new(systems.len()); systems.len()];
    for (index, current) in systems.iter().enumerate() {
        for (earlier, other) in systems[..=index].iter().enumerate() {
            if conflicts(current, other) {
                sets[index].insert(earlier);
                sets[earlier].insert(index);
            }
        }
    }
    sets
}

const WORD_BITS: usize = usize::BITS as usize;

/// Schedules of up to 128 systems keep their bit sets inline.
#[derive(Clone, Default)]
pub(super) struct SystemBits(SmallVec<[usize; 2]>);

impl SystemBits {
    pub(super) fn new(count: usize) -> Self {
        Self(smallvec![0; count.div_ceil(WORD_BITS)])
    }

    /// Clears every bit and sizes the set for `count` systems, keeping its allocation.
    pub(super) fn reset(&mut self, count: usize) {
        self.0.clear();
        self.0.resize(count.div_ceil(WORD_BITS), 0);
    }

    pub(super) fn insert(&mut self, index: usize) {
        self.0[index / WORD_BITS] |= 1 << (index % WORD_BITS);
    }

    pub(super) fn remove(&mut self, index: usize) {
        self.0[index / WORD_BITS] &= !(1 << (index % WORD_BITS));
    }

    pub(super) fn is_disjoint(&self, other: &Self) -> bool {
        self.0
            .iter()
            .zip(&other.0)
            .all(|(left, right)| left & right == 0)
    }

    pub(super) fn clear(&mut self) {
        self.0.fill(0);
    }

    pub(super) fn insert_intersection(&mut self, left: &Self, right: &Self) {
        for ((output, left), right) in self.0.iter_mut().zip(&left.0).zip(&right.0) {
            *output |= left & right;
        }
    }

    pub(super) fn words(&self) -> usize {
        self.0.len()
    }

    pub(super) fn ones_in_word(&self, word: usize) -> impl Iterator<Item = usize> + use<> {
        let mut bits = self.0[word];
        std::iter::from_fn(move || {
            if bits == 0 {
                return None;
            }
            let index = word * WORD_BITS + bits.trailing_zeros() as usize;
            bits &= bits - 1;
            Some(index)
        })
    }
}
