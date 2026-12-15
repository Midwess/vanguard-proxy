use super::{
    HandlerPolling, Orchestrator, OrderedEvents, executor, scratch::Pools,
    system_schedule::SystemSchedule,
};
use crate::orchestrator::{Components, EventHandlers, World};
use crate::{Error, Result};
use std::marker::PhantomData;

/// A numeric event schedule. Scoped turns and component dispatches share
/// one lookup; the latter still run through the regular SEC executor.
/// Component follow-ups can target other component events in this schedule.
pub struct IndexedOrchestrator<H, P> {
    orchestrator: Orchestrator,
    entries: Vec<Option<Entry<H, P>>>,
}

pub struct IndexedSchedule<H, P> {
    schedule: SystemSchedule,
    entries: Vec<Option<Entry<H, P>>>,
}

enum Entry<H, P> {
    Scoped(H),
    Components { block: usize, preparation: P },
}

impl<H, P> IndexedSchedule<H, P> {
    pub fn new(key_count: usize) -> Self {
        Self {
            schedule: SystemSchedule::default(),
            entries: std::iter::repeat_with(|| None).take(key_count).collect(),
        }
    }

    pub fn scoped(&mut self, key: i64, handler: H) -> Result<()> {
        let index = self.vacant(key)?;
        self.entries[index] = Some(Entry::Scoped(handler));
        Ok(())
    }

    pub fn components<T>(&mut self, key: i64, preparation: P, handlers: T) -> Result<()>
    where
        (EventHandlers<i64, T>, ()): OrderedEvents,
    {
        use super::config::BuildSchedule;
        let index = self.vacant(key)?;
        let block = self.schedule.events.len();
        (EventHandlers::new(key, handlers), ()).build(&mut self.schedule)?;
        self.entries[index] = Some(Entry::Components { block, preparation });
        Ok(())
    }

    fn vacant(&self, key: i64) -> Result<usize> {
        let index = usize::try_from(key).map_err(|_| Error::InvalidEventKey(key))?;
        match self.entries.get(index) {
            Some(None) => Ok(index),
            Some(Some(_)) => Err(Error::DuplicateEventKey(key)),
            None => Err(Error::InvalidEventKey(key)),
        }
    }

    pub fn compile(mut self) -> IndexedOrchestrator<H, P> {
        self.schedule.compile_conflicts();
        IndexedOrchestrator {
            orchestrator: Orchestrator {
                engine: super::Local {
                    schedule: self.schedule,
                    pools: Pools::default(),
                    thread: PhantomData,
                },
            },
            entries: self.entries,
        }
    }
}

impl<H, P: Copy> IndexedOrchestrator<H, P> {
    pub fn handler(&self, key: u64) -> Option<IndexedHandler<'_, H, P>> {
        match self.entries.get(usize::try_from(key).ok()?)?.as_ref()? {
            Entry::Scoped(handler) => Some(IndexedHandler::Scoped(handler)),
            Entry::Components { block, preparation } => Some(IndexedHandler::Components {
                dispatch: IndexedDispatch {
                    orchestrator: &self.orchestrator,
                    block: *block,
                },
                preparation: *preparation,
            }),
        }
    }
}

pub enum IndexedHandler<'a, H, P> {
    Scoped(&'a H),
    Components {
        dispatch: IndexedDispatch<'a>,
        preparation: P,
    },
}

pub struct IndexedDispatch<'a> {
    orchestrator: &'a Orchestrator,
    block: usize,
}

impl IndexedDispatch<'_> {
    pub fn run(
        &self,
        components: &mut Components,
        world: &World,
    ) -> impl Future<Output = Result<()>> {
        let (components, storage) = components.dispatch_parts();
        executor::run(
            &self.orchestrator.engine.schedule,
            executor::Event::Indexed(self.block),
            components,
            world,
            storage,
            &self.orchestrator.engine.pools,
            HandlerPolling::Auto,
        )
    }
}
