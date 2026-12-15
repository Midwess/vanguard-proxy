//! Execution runtimes, worker pools, and component declarations for SEC.

extern crate self as sec;

pub mod entity;
mod error;
pub mod orchestrator;
pub mod tasks;

pub use error::{Error, Result};
pub use orchestrator::{
    AsyncComponent, Bundle, ComponentDeclaration, ComponentSet, Components, EventDeclarations,
    EventHandlers, Flow, Mut, Orchestrator, OrderedEvents, Parallel, Read, Res, ReturnValue,
    Returned, World,
};
/// Enables `yield_event!(event)` in an async handler registered with `orchestrator!`.
///
/// ```
/// use sec::{Orchestrator, orchestrator, stream_events};
///
/// #[derive(PartialEq)]
/// enum Event {
///     Start,
///     Ready,
/// }
///
/// #[stream_events]
/// async fn start() -> sec::Result<()> {
///     yield_event!(Event::Ready);
///     Ok(())
/// }
///
/// let _schedule = Orchestrator::new(orchestrator! {
///     on Event::Start { async start; }
/// })?;
/// # Ok::<_, sec::Error>(())
/// ```
pub use sec_stream_events::stream_events;
pub use tasks::local_pool;
#[cfg(feature = "parallel-pools")]
pub use tasks::{Task, task_pool, thread_pool};

#[doc(hidden)]
pub mod __private {
    pub use crate::orchestrator::StreamEmitter;
}

// Keep the existing syntax and matcher rules when adding features or refactoring.
// Change them or add a rule only when the user explicitly requests a macro syntax change.
/// Declares which components respond to each event.
#[macro_export]
macro_rules! orchestrator {
    (on $event:path { $($handlers:tt)+ } $($rest:tt)*) => {
        (
            $crate::EventHandlers::new($event, $crate::orchestrator!(@handlers $($handlers)+)),
            $crate::orchestrator!($($rest)*),
        )
    };
    () => { () };
    (@handlers) => { () };
    (@handlers async $handler:path; $($rest:tt)*) => {
        ($crate::AsyncComponent::new($handler), $crate::orchestrator!(@handlers $($rest)*))
    };
    (@handlers parallel { $($handlers:tt)+ } $($rest:tt)*) => {
        (
            $crate::Parallel::new($crate::orchestrator!(@handlers $($handlers)+)),
            $crate::orchestrator!(@handlers $($rest)*),
        )
    };
}
