//! The SEC scheduler owns its threads. A worker takes the next eligible
//! handler itself and only advertises independent work to other workers.
use super::super::{SharedComponents, future_storage::FutureStorage, system::SharedSystem};
use super::{
    Orchestrator,
    config::BuildSchedule,
    events::{EventBlocks, EventMatcher},
    system_schedule::SystemBits,
    threads::{Job, Threads},
};
use crate::{Error, Result};
use async_channel::Sender;
use futures_util::FutureExt;
use std::{
    any::Any,
    collections::VecDeque,
    ops::Range,
    sync::{Arc, Mutex},
};
use tokio::sync::{OwnedSemaphorePermit, oneshot};

pub struct Threaded {
    plan: Arc<Plan>,
    threads: Threads,
}

type Matcher = Box<dyn Fn(&dyn Any) -> bool + Send + Sync>;

#[derive(Default)]
pub(in crate::orchestrator) struct Plan {
    pub(super) systems: Vec<Box<dyn SharedSystem>>,
    events: Vec<(Matcher, Vec<Range<usize>>)>,
    conflicts: Vec<SystemBits>,
}

impl Plan {
    pub(super) fn add_event(
        &mut self,
        matches: impl Fn(&dyn Any) -> bool + Send + Sync + 'static,
        steps: Vec<Range<usize>>,
    ) {
        self.events.push((Box::new(matches), steps));
    }

    pub(super) fn matching_blocks(&self, event: &dyn Any) -> Option<EventBlocks> {
        let blocks: EventBlocks = self
            .events
            .iter()
            .enumerate()
            .filter_map(|(i, (matches, _))| matches(event).then_some(i))
            .collect();
        (!blocks.is_empty()).then_some(blocks)
    }

    fn compile(&mut self) {
        self.conflicts = super::system_schedule::conflict_sets(&self.systems, |a, b| {
            a.access()
                .iter()
                .any(|left| b.access().iter().any(|right| left.conflicts(*right)))
        });
    }
}

impl Orchestrator {
    /// Start one schedule on persistent SEC threads. An async handler may
    /// create thread-local state. Only its declaration and shared inputs
    /// must be safe to access from multiple threads.
    #[allow(private_bounds)]
    pub fn with_threads(
        declarations: impl BuildSchedule<Plan>,
        threads: usize,
    ) -> Result<Orchestrator<Threaded>> {
        Self::start(
            declarations,
            "sec",
            threads,
            crate::ready_tasks::MAX_ACTIVE,
            threads,
        )
    }

    /// Configure thread names, active futures per thread and queued local jobs.
    #[allow(private_bounds)]
    pub fn start(
        declarations: impl BuildSchedule<Plan>,
        name: &str,
        threads: usize,
        active: usize,
        capacity: usize,
    ) -> Result<Orchestrator<Threaded>> {
        let mut plan = Plan::default();
        declarations.build(&mut plan)?;
        plan.compile();
        Ok(Orchestrator {
            engine: Threaded {
                plan: Arc::new(plan),
                threads: Threads::start(name, threads, active, capacity)?,
            },
        })
    }
}

impl Orchestrator<Threaded> {
    /// Construct and pin an owner-local future on one of this schedule's
    /// threads. Used for guest admission and other thread-affine work.
    pub async fn run_local<T: Send + 'static, F: Future<Output = T> + 'static>(
        &self,
        start: impl FnOnce() -> F + Send + 'static,
    ) -> Result<T> {
        self.engine.threads.run(start).await
    }

    /// Dispatch on the existing threads. Dropping the caller cancels queued
    /// and suspended handlers. Running CPU work must yield to see cancellation.
    pub async fn dispatch(&self, event: &impl Any, entity: &Arc<SharedComponents>) -> Result<()> {
        let Threaded { plan, threads } = &self.engine;
        let Some(blocks) = plan.matching_blocks(event) else {
            return Ok(());
        };
        let permit = threads
            .events
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Error::PoolClosed)?;
        let (reply, result) = oneshot::channel();
        let (_cancel, cancelled) = async_channel::bounded(1);
        let progress = Progress {
            invocations: vec![Invocation::new(plan, blocks)],
            running: SystemBits::new(plan.systems.len()),
            counts: vec![0; plan.systems.len()],
            active: 0,
            outcome: None,
        };
        let dispatch = Arc::new(Dispatch {
            plan: plan.clone(),
            entity: entity.clone(),
            progress: Mutex::new(progress),
            reply: Some(reply),
            cancelled,
            _permit: permit,
        });
        {
            let mut progress = dispatch.progress.lock().expect("SEC schedule lock");
            dispatch.publish(&mut progress, &threads.queue)?;
            if progress.active == 0 {
                return Ok(());
            }
        }
        // Only active and queued jobs retain the dispatch. The last job
        // releases all component guards before reporting the result.
        drop(dispatch);
        result.await.map_err(|_| Error::PoolClosed)?
    }
}

pub(super) struct Dispatch {
    plan: Arc<Plan>,
    entity: Arc<SharedComponents>,
    progress: Mutex<Progress>,
    cancelled: async_channel::Receiver<()>,
    reply: Option<oneshot::Sender<Result<()>>>,
    _permit: OwnedSemaphorePermit,
}

struct Progress {
    invocations: Vec<Invocation>,
    running: SystemBits,
    counts: Vec<usize>,
    active: usize,
    outcome: Option<Result<()>>,
}

struct Invocation {
    steps: VecDeque<Range<usize>>,
    ready: Vec<usize>,
    active: usize,
}

impl Invocation {
    fn new(plan: &Plan, blocks: EventBlocks) -> Self {
        let steps = blocks
            .into_iter()
            .flat_map(|block| plan.events[block].1.iter().cloned())
            .collect();
        let mut invocation = Self {
            steps,
            ready: Vec::new(),
            active: 0,
        };
        invocation.advance();
        invocation
    }

    fn advance(&mut self) {
        while self.active == 0 && self.ready.is_empty() {
            let Some(step) = self.steps.pop_front() else {
                break;
            };
            self.ready.extend(step);
        }
    }
}

impl Progress {
    fn eligible(&self, plan: &Plan) -> Option<(usize, usize)> {
        self.invocations
            .iter()
            .enumerate()
            .find_map(|(i, invocation)| {
                invocation
                    .ready
                    .iter()
                    .position(|&system| plan.conflicts[system].is_disjoint(&self.running))
                    .map(|index| (i, index))
            })
    }

    fn claim(&mut self, plan: &Plan) -> Option<(usize, usize)> {
        let (i, index) = self.eligible(plan)?;
        let invocation = &mut self.invocations[i];
        let system = invocation.ready.remove(index);
        invocation.active += 1;
        self.active += 1;
        self.running.insert(system);
        self.counts[system] += 1;
        Some((i, system))
    }

    fn complete(
        &mut self,
        plan: &Plan,
        (i, system): (usize, usize),
        follow_up: Option<EventBlocks>,
    ) {
        self.counts[system] -= 1;
        if self.counts[system] == 0 {
            self.running.remove(system);
        }
        self.invocations[i].active -= 1;
        self.active -= 1;
        self.invocations[i].advance();
        if let Some(blocks) = follow_up {
            let next = Invocation::new(plan, blocks);
            if let Some(slot) = self
                .invocations
                .iter_mut()
                .find(|v| v.active == 0 && v.ready.is_empty())
            {
                *slot = next;
            } else {
                self.invocations.push(next);
            }
        }
    }
}

pub(super) type Work = (usize, usize);

impl Drop for Dispatch {
    fn drop(&mut self) {
        if let Ok(progress) = self.progress.get_mut()
            && let Some(outcome) = progress.outcome.take()
            && let Some(reply) = self.reply.take()
        {
            let _ = reply.send(outcome);
        }
    }
}

impl Dispatch {
    // The caller publishes independent initial handlers directly. A worker
    // keeps the next continuation and advertises only additional parallelism.
    // No job carries arguments, borrows, futures or a reply channel.
    fn publish(self: &Arc<Self>, progress: &mut Progress, queue: &Sender<Job>) -> Result<()> {
        while progress.active < crate::ready_tasks::MAX_ACTIVE {
            let Some(work) = progress.claim(&self.plan) else {
                break;
            };
            queue
                .try_send(Job::Event(self.clone(), work))
                .map_err(|_| Error::PoolClosed)?;
        }
        Ok(())
    }

    pub(super) async fn execute(self: Arc<Self>, mut work: Work, queue: &Sender<Job>) {
        let mut storage = FutureStorage::default();
        let mut remaining = super::EVENTS_PER_YIELD;
        loop {
            storage.reset();
            let system = &self.plan.systems[work.1];
            let result = tokio::select! {
                biased;
                _ = self.cancelled.recv() => return,
                result = std::panic::AssertUnwindSafe(system.run(&self.entity, EventMatcher::Shared(&self.plan), &storage)).catch_unwind() => result.unwrap_or(Err(Error::HandlerPanicked)),
            };
            {
                let mut progress = self.progress.lock().expect("SEC schedule lock");
                if progress.outcome.is_some() {
                    return;
                }
                match result {
                    Ok(next) => progress.complete(&self.plan, work, next),
                    Err(err) => {
                        progress.outcome = Some(Err(err));
                        drop(progress);
                        self.cancelled.close();
                        return;
                    }
                }
                let Some(next) = progress.claim(&self.plan) else {
                    if progress.active == 0 {
                        progress.outcome = Some(Ok(()));
                    }
                    return;
                };
                work = next;
                if self.publish(&mut progress, queue).is_err() {
                    return;
                }
            }
            // Give other active SEC slots a turn even when every continuation
            // completes synchronously and therefore never requests a wake.
            remaining -= 1;
            if remaining == 0 {
                remaining = super::EVENTS_PER_YIELD;
                futures_lite::future::yield_now().await;
            }
        }
    }
}
