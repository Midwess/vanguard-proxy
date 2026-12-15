// Adapted from Compallm SEC (9b9c92f8). Copyright 2026 The Compallm Contributors.
// Modified for Osant: yielded events removed. SPDX-License-Identifier: Elastic-2.0.

use super::super::{
    World,
    future_storage::{FutureStorage, HandlerResult, StoredFuture},
    state::ComponentValues,
};
use super::buffered::{BUFFER_THRESHOLD, EmittingSet, HandlerPolling};
use super::{
    events::{EventBlocks, EventMatcher},
    scratch::{Pools, Scratch, give_back, lend},
    system_schedule::{SystemBits, SystemSchedule},
};
use crate::{Error, Result};
use smallvec::SmallVec;
use std::{
    any::Any,
    collections::VecDeque,
    future::{Future, poll_fn},
    mem,
    ops::Range,
    pin::Pin,
    task::{Context, Poll},
};

const ROUNDS_PER_POLL: usize = 16;
/// Events one dispatch runs at once. Further follow-ups wait in a backlog, and the
/// handlers that emitted them stay suspended until a slot frees.
const MAX_IN_FLIGHT_EVENTS: usize = 64;
/// Running handlers kept inline. Schedules that can exceed it lend grown storage instead.
const RUNNING_INLINE: usize = 2;

pub(super) enum Event<'a> {
    Match(&'a dyn Any),
    Indexed(usize),
}

/// Dispatches one event.
///
/// The body is an `async move` block rather than an `async fn`, which would store
/// each argument twice in the state machine every connection holds.
#[expect(
    clippy::manual_async_fn,
    reason = "An async fn keeps a second copy of each argument in the dispatch future."
)]
pub(super) fn run(
    schedule: &SystemSchedule,
    event: Event<'_>,
    components: &ComponentValues,
    world: &World,
    storage: &mut FutureStorage,
    pools: &Pools,
    polling: HandlerPolling,
) -> impl Future<Output = Result<()>> {
    async move {
        let events = EventMatcher::new(&schedule.events);
        let blocks = match event {
            Event::Indexed(index) => SmallVec::from_buf([index]),
            Event::Match(event) => match events.matching_blocks(event) {
                Some(blocks) => blocks,
                None => return Ok(()),
            },
        };

        let can_emit = blocks.iter().any(|&index| schedule.events[index].can_emit);
        storage.prepare(can_emit);
        if !can_emit {
            // Single-handler steps await their stored handler directly. Only parallel
            // groups build a nested future, so the common path copies no extra state.
            for &block in &blocks {
                for step in &schedule.events[block].steps {
                    storage.reset();
                    // Vanguard: `Flow::Stop` finishes the dispatch; see VANGUARD.md.
                    let result = if step.len() == 1 {
                        schedule.systems[step.start]
                            .run(components, world, events, storage)
                            .await
                            .map(drop)
                    } else {
                        super::single_event::run_group(
                            schedule,
                            step.clone(),
                            components,
                            world,
                            events,
                            storage,
                            &pools.wake_sets,
                            polling,
                        )
                        .await
                    };
                    if let Err(error) = result {
                        return finish(Err(error));
                    }
                }
            }
            return Ok(());
        }

        let mut lease = pools.scratch.lease();
        finish(
            run_emitting(
                schedule, blocks, components, world, storage, &mut lease, events, polling,
            )
            .await,
        )
    }
}

// Vanguard: see VANGUARD.md.
/// A handler's `Flow::Stop` unwinds the executor like an error; the dispatch itself succeeded.
fn finish(result: Result<()>) -> Result<()> {
    match result {
        Err(Error::Stopped) => Ok(()),
        other => other,
    }
}

/// Runs an event whose handlers can emit follow-up events.
///
/// The executor's vectors live in leased scratch rather than in this future, which
/// keeps every dispatch future small and lets wide schedules reuse grown buffers.
/// The returned future owns the execution state directly instead of an `async fn`
/// frame that would also hold copies of the arguments.
#[allow(clippy::too_many_arguments)] // Keep the borrowed dispatch inputs in the existing future layout.
fn run_emitting<'a>(
    schedule: &'a SystemSchedule,
    blocks: EventBlocks,
    components: &'a ComponentValues,
    world: &'a World,
    storage: &'a FutureStorage,
    scratch: &'a mut Scratch,
    events: EventMatcher<'a>,
    polling: HandlerPolling,
) -> impl Future<Output = Result<()>> + 'a {
    let systems = schedule.systems.len();
    let Scratch {
        invocations,
        backlog,
        handlers,
        counts,
        running,
        released,
    } = scratch;
    invocations.clear();
    invocations.push(Some(Invocation::new(blocks, schedule)));
    backlog.clear();
    counts.clear();
    counts.resize(systems, 0);
    running.reset(systems);
    released.reset(systems);
    let wide = schedule.widest_step >= RUNNING_INLINE;
    let mut execution = Execution {
        queue: Queue {
            slots: invocations,
            backlog,
        },
        handlers: Handlers {
            schedule,
            components,
            world,
            storage,
            events,
            running: if wide {
                lend(handlers)
            } else {
                SmallVec::new()
            },
            polling,
            buffered: match polling {
                HandlerPolling::Growable | HandlerPolling::Bounded => {
                    Some(Box::new(EmittingSet::new(polling, schedule.widest_step)))
                }
                HandlerPolling::Auto | HandlerPolling::Scan => None,
            },
            running_systems: running,
            running_counts: counts,
            released,
        },
    };
    let mut lent_home = wide.then_some(handlers);
    poll_fn(move |cx| {
        let result = execution.poll(cx);
        if result.is_pending() {
            return Poll::Pending;
        }
        if let Some(home) = lent_home.take() {
            give_back(home, mem::take(&mut execution.handlers.running));
        }
        result
    })
}

pub(super) struct Invocation {
    blocks: EventBlocks,
    block: usize,
    step: usize,
    next: Range<usize>,
    blocked: SmallVec<[usize; 2]>,
    pending: usize,
}

impl Invocation {
    fn new(blocks: EventBlocks, schedule: &SystemSchedule) -> Self {
        let next = schedule.events[blocks[0]].steps[0].clone();
        Self {
            blocks,
            block: 0,
            step: 0,
            next,
            blocked: SmallVec::new(),
            pending: 0,
        }
    }

    fn advance(&mut self, schedule: &SystemSchedule) -> bool {
        self.step += 1;
        if self.step == schedule.events[self.blocks[self.block]].steps.len() {
            self.block += 1;
            self.step = 0;
        }
        let Some(&block) = self.blocks.get(self.block) else {
            return false;
        };
        self.next = schedule.events[block].steps[self.step].clone();
        true
    }
}

pub(super) struct Running<'a> {
    pub(super) future: StoredFuture<'a>,
    pub(super) invocation: usize,
    pub(super) system: usize,
}

impl Future for Running<'_> {
    type Output = (usize, usize, HandlerResult);

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let invocation = self.invocation;
        let system = self.system;
        Pin::new(&mut self.future)
            .poll(cx)
            .map(|result| (invocation, system, result))
    }
}

struct Execution<'a> {
    queue: Queue<'a>,
    handlers: Handlers<'a>,
}

/// The events of one dispatch: up to [`MAX_IN_FLIGHT_EVENTS`] running, the rest waiting.
struct Queue<'a> {
    slots: &'a mut Invocations,
    backlog: &'a mut VecDeque<EventBlocks>,
}

struct Handlers<'a> {
    schedule: &'a SystemSchedule,
    components: &'a ComponentValues,
    world: &'a World,
    storage: &'a FutureStorage,
    events: EventMatcher<'a>,
    running: SmallVec<[Running<'a>; RUNNING_INLINE]>,
    buffered: Option<Box<EmittingSet<'a>>>,
    polling: HandlerPolling,
    running_systems: &'a mut SystemBits,
    running_counts: &'a mut [usize],
    released: &'a mut SystemBits,
}

pub(super) type Invocations = Vec<Option<Invocation>>;

impl Queue<'_> {
    /// Runs follow-ups in emission order, queueing those that find no free slot.
    fn admit(&mut self, schedule: &SystemSchedule, follow_up: Option<EventBlocks>) {
        if let Some(blocks) = follow_up {
            if !self.backlog.is_empty() {
                self.backlog.push_back(blocks);
            } else if let Err(blocks) = self.insert(schedule, blocks) {
                self.backlog.push_back(blocks);
            }
        }
    }

    /// Moves waiting follow-ups into slots that finished events freed.
    fn drain(&mut self, schedule: &SystemSchedule) -> bool {
        let mut moved = false;
        while let Some(blocks) = self.backlog.pop_front() {
            if let Err(blocks) = self.insert(schedule, blocks) {
                self.backlog.push_front(blocks);
                break;
            }
            moved = true;
        }
        moved
    }

    fn insert(
        &mut self,
        schedule: &SystemSchedule,
        blocks: EventBlocks,
    ) -> std::result::Result<(), EventBlocks> {
        if let Some(free) = self.slots.iter_mut().find(|slot| slot.is_none()) {
            *free = Some(Invocation::new(blocks, schedule));
        } else if self.slots.len() < MAX_IN_FLIGHT_EVENTS {
            self.slots.push(Some(Invocation::new(blocks, schedule)));
        } else {
            return Err(blocks);
        }
        Ok(())
    }

    fn is_finished(&self) -> bool {
        self.backlog.is_empty() && self.slots.iter().all(Option::is_none)
    }
}

impl Execution<'_> {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>> {
        let handlers = &mut self.handlers;
        handlers.poll_running(&mut self.queue, cx)?;

        for _ in 0..ROUNDS_PER_POLL {
            let mut advanced = false;
            let mut emitted = false;
            let mut index = 0;
            while index < self.queue.slots.len() {
                let slot = &mut self.queue.slots[index];
                let Some(invocation) = slot.as_mut() else {
                    index += 1;
                    continue;
                };
                for _ in 0..ROUNDS_PER_POLL {
                    let follow_up = handlers.admit(index, invocation, cx)?;
                    let has_follow_up = follow_up.is_some();
                    let finished = invocation.pending == 0
                        && invocation.blocked.is_empty()
                        && invocation.next.is_empty();
                    let mut done = false;
                    if finished {
                        advanced = true;
                        done = !invocation.advance(handlers.schedule);
                    }
                    if has_follow_up || done || !finished {
                        if done {
                            *slot = None;
                        }
                        if has_follow_up {
                            self.queue.admit(handlers.schedule, follow_up);
                            emitted = true;
                        }
                        break;
                    }
                }
                index += 1;
            }
            if !self.queue.backlog.is_empty() && self.queue.drain(handlers.schedule) {
                emitted = true;
            }
            if !emitted {
                handlers.released.clear();
            }
            if self.queue.is_finished() {
                return Poll::Ready(Ok(()));
            }
            if !advanced && !emitted {
                return Poll::Pending;
            }
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

impl Handlers<'_> {
    fn poll_running(&mut self, queue: &mut Queue<'_>, cx: &mut Context<'_>) -> Result<()> {
        if self.buffered.is_some() {
            return self.poll_buffered(queue, cx);
        }

        self.poll_scan(queue, cx)
    }

    fn poll_scan(&mut self, queue: &mut Queue<'_>, cx: &mut Context<'_>) -> Result<()> {
        let mut index = 0;
        while index < self.running.len() {
            match Pin::new(&mut self.running[index].future).poll(cx) {
                Poll::Ready(result) => {
                    let Running {
                        future,
                        invocation,
                        system,
                        ..
                    } = self.running.swap_remove(index);
                    drop(future);
                    self.complete(queue.slots, invocation, system);
                    queue.admit(self.schedule, result?);
                }
                Poll::Pending => index += 1,
            }
        }
        Ok(())
    }

    fn complete(&mut self, invocations: &mut Invocations, invocation: usize, system: usize) {
        invocations[invocation]
            .as_mut()
            .expect("running event")
            .pending -= 1;
        self.running_counts[system] -= 1;
        if self.running_counts[system] == 0 {
            self.running_systems.remove(system);
            self.released.insert(system);
        }
    }

    fn poll_buffered(&mut self, queue: &mut Queue<'_>, cx: &mut Context<'_>) -> Result<()> {
        while let Poll::Ready(Some((invocation, system, result))) = self
            .buffered
            .as_mut()
            .expect("buffered polling")
            .poll_next(cx)
        {
            self.complete(queue.slots, invocation, system);
            queue.admit(self.schedule, result?);
        }
        Ok(())
    }

    fn admit(
        &mut self,
        index: usize,
        invocation: &mut Invocation,
        cx: &mut Context<'_>,
    ) -> Result<Option<EventBlocks>> {
        let mut blocked = 0;
        while blocked < invocation.blocked.len() {
            let system = invocation.blocked[blocked];
            if !self.schedule.conflicts[system].is_disjoint(self.released) && self.can_start(system)
            {
                invocation.blocked.remove(blocked);
                let (pending, follow_up) = self.start(index, system, cx)?;
                invocation.pending += pending;
                if follow_up.is_some() {
                    return Ok(follow_up);
                }
            } else {
                blocked += 1;
            }
        }
        for system in invocation.next.by_ref() {
            if self.can_start(system) {
                let (pending, follow_up) = self.start(index, system, cx)?;
                invocation.pending += pending;
                if follow_up.is_some() {
                    return Ok(follow_up);
                }
            } else {
                invocation.blocked.push(system);
            }
        }
        Ok(None)
    }

    fn can_start(&self, system: usize) -> bool {
        self.schedule.conflicts[system].is_disjoint(self.running_systems)
    }

    fn start(
        &mut self,
        invocation: usize,
        system: usize,
        cx: &mut Context<'_>,
    ) -> Result<(usize, Option<EventBlocks>)> {
        let mut future = self.schedule.systems[system].run(
            self.components,
            self.world,
            self.events,
            self.storage,
        );
        if let Poll::Ready(result) = Pin::new(&mut future).poll(cx) {
            return Ok((0, result?));
        }
        let running = Running {
            future,
            invocation,
            system,
        };
        if let Some(buffered) = &mut self.buffered {
            buffered.push(running);
        } else {
            self.running.push(running);
            if self.polling == HandlerPolling::Auto && self.running.len() == BUFFER_THRESHOLD {
                let capacity = self.schedule.widest_step.max(BUFFER_THRESHOLD);
                let mut buffered = Box::new(EmittingSet::new(HandlerPolling::Bounded, capacity));
                for handler in self.running.drain(..) {
                    buffered.push(handler);
                }
                self.buffered = Some(buffered);
            }
        }
        self.running_counts[system] += 1;
        self.running_systems.insert(system);
        Ok((1, None))
    }
}
