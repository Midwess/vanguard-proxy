// Adapted from Compallm SEC (9b9c92f8). Copyright 2026 The Compallm Contributors.
// Modified for Osant: yielded events removed. SPDX-License-Identifier: Elastic-2.0.

use super::super::{World, future_storage::FutureStorage, state::ComponentValues};
use super::{
    EventMatcher, HandlerPolling,
    buffered::{BUFFER_THRESHOLD, StepSet},
    scratch::{Lease, Pool},
    system_schedule::{SystemBits, SystemSchedule},
    wake_set::WakeSet,
};
use crate::Result;
use std::{
    future::{Future, poll_fn},
    ops::Range,
    pin::Pin,
    task::{Context, Poll},
};

/// Runs one parallel group to completion.
///
/// The returned future owns the group's state directly. An `async fn` would also
/// keep a second copy of its arguments and pointers from the poll closure to them.
#[allow(clippy::too_many_arguments)] // Keep the borrowed dispatch inputs in the existing future layout.
pub(super) fn run_group<'a>(
    schedule: &'a SystemSchedule,
    step: Range<usize>,
    components: &'a ComponentValues,
    world: &'a World,
    events: EventMatcher<'a>,
    storage: &'a FutureStorage,
    wake_sets: &'a Pool<WakeSet>,
    polling: HandlerPolling,
) -> impl Future<Output = Result<()>> + 'a {
    // The handler futures live in the entity's arena, which resets before every step,
    // so the dispatch future holds a slice reference instead of eight inline slots.
    let mut futures = storage.slots(step.len());
    let mut running = SystemBits::new(schedule.systems.len());
    let mut ready = SystemBits::new(schedule.systems.len());
    let mut blocked = SystemBits::new(schedule.systems.len());
    let mut remaining = step.len();
    let mut pending = 0;
    let mut buffered = match polling {
        HandlerPolling::Growable | HandlerPolling::Bounded => {
            Some(Box::new(StepSet::new(polling, remaining)))
        }
        HandlerPolling::Auto | HandlerPolling::Scan => None,
    };
    let can_promote = polling == HandlerPolling::Auto && remaining >= BUFFER_THRESHOLD;
    // A wide group under Auto polling borrows per-handler wakers and then polls only
    // the handlers they report, without allocating a set for every step.
    let mut selective: Option<Lease<'a, WakeSet>> = None;
    for system in step.clone() {
        ready.insert(system);
    }

    poll_fn(move |cx| {
        if let Some(set) = &mut buffered {
            while let Poll::Ready(Some((system, result))) = set.poll_next(cx) {
                result?;
                running.remove(system);
                ready.insert_intersection(&schedule.conflicts[system], &blocked);
                remaining -= 1;
            }
        } else if let Some(wakes) = &selective {
            wakes.register(cx.waker());
            for offset in wakes.woken() {
                let Some(future) = futures.get_mut(offset).and_then(Option::as_mut) else {
                    continue;
                };
                let mut handler_cx = Context::from_waker(wakes.waker(offset));
                if let Poll::Ready(result) = Pin::new(future).poll(&mut handler_cx) {
                    futures[offset] = None;
                    let system = step.start + offset;
                    running.remove(system);
                    ready.insert_intersection(&schedule.conflicts[system], &blocked);
                    remaining -= 1;
                    result?;
                }
            }
        } else {
            for word in 0..running.words() {
                for system in running.ones_in_word(word) {
                    let slot = &mut futures[system - step.start];
                    let future = slot.as_mut().expect("running handler");
                    if let Poll::Ready(result) = Pin::new(future).poll(cx) {
                        *slot = None;
                        running.remove(system);
                        ready.insert_intersection(&schedule.conflicts[system], &blocked);
                        remaining -= 1;
                        pending -= 1;
                        result?;
                    }
                }
            }
        }
        let mut registered = false;
        for word in 0..ready.words() {
            for system in ready.ones_in_word(word) {
                ready.remove(system);
                if !schedule.conflicts[system].is_disjoint(&running) {
                    blocked.insert(system);
                    continue;
                }
                blocked.remove(system);
                let offset = system - step.start;
                let mut future = schedule.systems[system].run(components, world, events, storage);
                let polled = match &selective {
                    Some(wakes) => {
                        Pin::new(&mut future).poll(&mut Context::from_waker(wakes.waker(offset)))
                    }
                    None => Pin::new(&mut future).poll(cx),
                };
                match polled {
                    Poll::Pending => {
                        running.insert(system);
                        if let Some(set) = &mut buffered {
                            set.push(system, future);
                            registered = true;
                        } else {
                            futures[offset] = Some(future);
                            pending += 1;
                            if can_promote && selective.is_none() && pending == BUFFER_THRESHOLD {
                                let mut wakes = wake_sets.lease();
                                wakes.prepare(step.len());
                                // The handlers so far registered the group's waker, so each
                                // is polled once more with its own.
                                for (offset, slot) in futures.iter().enumerate() {
                                    if slot.is_some() {
                                        wakes.mark(offset);
                                    }
                                }
                                selective = Some(wakes);
                                registered = true;
                            }
                        }
                    }
                    Poll::Ready(result) => {
                        remaining -= 1;
                        result?;
                    }
                }
            }
        }
        if remaining == 0 {
            Poll::Ready(Ok(()))
        } else {
            if registered {
                cx.waker().wake_by_ref();
            }
            Poll::Pending
        }
    })
}
