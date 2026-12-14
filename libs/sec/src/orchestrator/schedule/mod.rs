use crate::Result;
mod buffered;
mod config;
mod events;
mod executor;
mod scratch;
mod single_event;
mod system_schedule;
mod wake_set;

use super::{Components, World, system::Observer};
pub use buffered::HandlerPolling;
pub use config::OrderedEvents;
#[doc(hidden)]
pub use events::StreamEmitter;
pub(super) use events::{EventBlocks, EventMatcher, poll_stream_item};
use futures_lite::future::yield_now;
use scratch::Pools;
use std::{any::Any, marker::PhantomData, rc::Rc};
use system_schedule::SystemSchedule;

const EVENTS_PER_YIELD: usize = 16;

/// A compiled async schedule that can be shared by multiple entities.
pub struct Orchestrator {
    schedule: SystemSchedule,
    pools: Pools,
    thread: PhantomData<Rc<()>>,
}

impl Orchestrator {
    pub fn new(declarations: impl OrderedEvents) -> Result<Self> {
        let mut schedule = SystemSchedule::default();
        declarations.build(&mut schedule)?;
        schedule.compile_conflicts();
        Ok(Self {
            schedule,
            pools: Pools::default(),
            thread: PhantomData,
        })
    }

    /// Runs matching event blocks in declaration order and stops on error.
    ///
    /// Returns the executor's future directly rather than wrapping it in another
    /// async layer, which would copy the whole state machine on every dispatch.
    pub fn dispatch(
        &self,
        event: &impl Any,
        components: &mut Components,
        world: &World,
    ) -> impl Future<Output = Result<()>> {
        self.dispatch_with_polling(event, components, world, HandlerPolling::Auto)
    }

    /// Dispatches with an explicit strategy for polling running handlers.
    pub fn dispatch_with_polling(
        &self,
        event: &impl Any,
        components: &mut Components,
        world: &World,
        polling: HandlerPolling,
    ) -> impl Future<Output = Result<()>> {
        let (components, storage) = components.dispatch_parts();
        executor::run(
            &self.schedule,
            event,
            components,
            world,
            storage,
            &self.pools,
            polling,
        )
    }

    /// Observes and dispatches events until the observer returns `None`.
    ///
    /// Observers can declare `Read<T>`, `Mut<T>`, and `Res<T>` parameters.
    /// The observer releases its borrows before the event's handlers start.
    ///
    /// Dropping the run drops pending handlers and releases their component borrows.
    #[expect(
        private_bounds,
        reason = "The observer signature infers its parameters through an internal trait."
    )]
    pub async fn run<E: Any, P, O: Observer<P, E>>(
        &self,
        components: &mut Components,
        world: &World,
        mut observe: O,
    ) -> Result<()> {
        let state = O::bind()?;
        loop {
            for _ in 0..EVENTS_PER_YIELD {
                let Some(event) = observe.next(&state, components, world).await? else {
                    return Ok(());
                };
                self.dispatch(&event, components, world).await?;
            }
            yield_now().await;
        }
    }
}
