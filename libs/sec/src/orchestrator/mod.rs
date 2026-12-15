// Adapted from Compallm SEC (9b9c92f8). Copyright 2026 The Compallm Contributors.
// Modified for Osant: yielded events removed. SPDX-License-Identifier: Elastic-2.0.

mod event;
mod future_storage;
mod schedule;
mod scoped;
mod state;
mod system;

pub use crate::ready_tasks::DispatchQueue;
pub use event::{ComponentDeclaration, ComponentSet, EventDeclarations, EventHandlers, Parallel};
pub use schedule::{
    HandlerPolling, IndexedDispatch, IndexedHandler, IndexedOrchestrator, IndexedSchedule,
    Orchestrator, OrderedEvents, Threaded,
};
pub use scoped::{ScopedDispatch, ScopedFuture, ScopedStorage};
pub use state::{Bundle, Components, Mut, Read, Res, World};
pub use system::{AsyncComponent, Flow, ReturnValue, Returned, SharedComponents};

mod task_plan;
pub use task_plan::{Rule, TaskPlan};

mod owners;
pub use owners::{OwnerSlots, Recall};

mod resource;
pub use resource::{Exclusive, Lease, Reservation, Resource};
