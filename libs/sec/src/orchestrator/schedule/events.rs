// Adapted from Compallm SEC (9b9c92f8). Copyright 2026 The Compallm Contributors.
// Modified for Osant: yielded events removed. SPDX-License-Identifier: Elastic-2.0.

use super::system_schedule::EventSchedule;
use smallvec::SmallVec;
use std::any::Any;

pub(in crate::orchestrator) type EventBlocks = SmallVec<[usize; 1]>;

#[derive(Clone, Copy)]
pub(in crate::orchestrator) enum EventMatcher<'a> {
    Local(&'a [EventSchedule]),
    Shared(&'a super::threaded::Plan),
}

impl<'a> EventMatcher<'a> {
    pub(super) fn new(blocks: &'a [EventSchedule]) -> Self {
        Self::Local(blocks)
    }

    pub(in crate::orchestrator) fn matching_blocks(&self, event: &dyn Any) -> Option<EventBlocks> {
        let events = match self {
            Self::Local(events) => events,
            Self::Shared(plan) => return plan.matching_blocks(event),
        };
        let mut blocks = EventBlocks::new();
        for (index, block) in events.iter().enumerate() {
            if (block.matches)(event) {
                blocks.push(index);
            }
        }
        (!blocks.is_empty()).then_some(blocks)
    }
}
