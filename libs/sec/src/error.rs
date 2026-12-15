use std::io;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("missing or ambiguous resource access for event {0}")]
    InvalidAccess(i64),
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
    #[error("invalid indexed event key {0}")]
    InvalidEventKey(i64),
    #[error("duplicate indexed event key {0}")]
    DuplicateEventKey(i64),
    #[error("SEC handler panicked")]
    HandlerPanicked,
    #[error("invalid SEC scheduler limits")]
    InvalidPoolLimits,
    #[error("SEC scheduler closed")]
    PoolClosed,
    // Vanguard: see VANGUARD.md.
    /// A handler returned `Flow::Stop`. Dispatch turns this into success before returning,
    /// so callers never observe it; it travels as an error only to unwind the executor.
    #[doc(hidden)]
    #[error("dispatch stopped by a handler")]
    Stopped,
}
