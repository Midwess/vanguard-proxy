use std::io;

/// A result from SEC's scheduler, component, or pool APIs.
pub type Result<T> = std::result::Result<T, Error>;

/// An error in dispatch, component access, worker lifecycle, or I/O.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("component {0} is missing")]
    MissingComponent(&'static str),
    #[error("resource {0} is missing")]
    MissingResource(&'static str),
    #[error("component {0} is already borrowed")]
    ComponentBorrowed(&'static str),
    #[error("overlapping mutable component access")]
    ConflictingAccess,
    #[error("dispatch already has a return value")]
    DuplicateReturn,
    #[error("follow-up events wait on components held by the handlers emitting them")]
    EventStreamDeadlock,
    #[error("worker count and pool capacities must be positive")]
    InvalidPoolLimits,
    #[error("task pool closed")]
    PoolClosed,
    #[error("local worker exited during startup")]
    WorkerStartupFailed,
    /// A handler returned `Flow::Stop`. Dispatch turns this into success before returning,
    /// so callers never observe it; it travels as an error only to unwind the executor.
    #[doc(hidden)]
    #[error("dispatch stopped by a handler")]
    Stopped,
}
