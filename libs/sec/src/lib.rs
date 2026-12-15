//! Bounded, multithreaded scheduling and resource-aware event dispatch.

mod error;
pub mod orchestrator;

mod ready_tasks;

pub use error::{Error, Result};

pub use orchestrator::{
    AsyncComponent, Bundle, ComponentDeclaration, ComponentSet, Components, EventDeclarations,
    EventHandlers, Flow, HandlerPolling, Mut, Orchestrator, OrderedEvents, Parallel, Read, Res,
    ReturnValue, Returned, SharedComponents, Threaded, World,
};

/// Declares which components respond to each event.
// Adapted from Compallm SEC (9b9c92f8). Copyright 2026 The Compallm Contributors.
// Modified for Osant. SPDX-License-Identifier: Elastic-2.0.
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
