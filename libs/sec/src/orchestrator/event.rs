// Adapted from Compallm SEC (9b9c92f8). Copyright 2026 The Compallm Contributors.
// Modified for Osant: yielded events removed. SPDX-License-Identifier: Elastic-2.0.

use super::AsyncComponent;

/// Components declared for an event value.
#[derive(Clone)]
pub struct EventHandlers<Event, Handlers> {
    event: Event,
    handlers: Handlers,
}

impl<Event, Handlers> EventHandlers<Event, Handlers> {
    pub fn new(event: Event, handlers: Handlers) -> Self {
        Self { event, handlers }
    }

    pub fn event(&self) -> &Event {
        &self.event
    }

    pub fn handlers(&self) -> &Handlers {
        &self.handlers
    }

    pub(super) fn into_parts(self) -> (Event, Handlers) {
        (self.event, self.handlers)
    }
}

/// A group of components declared eligible to run together.
#[derive(Clone)]
pub struct Parallel<Handlers>(pub(super) Handlers);

impl<Handlers> Parallel<Handlers> {
    pub fn new(handlers: Handlers) -> Self {
        Self(handlers)
    }

    pub fn handlers(&self) -> &Handlers {
        &self.0
    }
}

/// A component or parallel group declared for a context.
pub trait ComponentDeclaration {}

impl<F, Params> ComponentDeclaration for AsyncComponent<F, Params> {}
impl<Handlers: ComponentSet> ComponentDeclaration for Parallel<Handlers> {}

/// A list of component declarations for a context.
pub trait ComponentSet {}

impl ComponentSet for () {}
impl<Handler: ComponentDeclaration, Rest: ComponentSet> ComponentSet for (Handler, Rest) {}

/// Event blocks declared for a context.
pub trait EventDeclarations {}

impl EventDeclarations for () {}
impl<Event, Handlers: ComponentSet, Rest: EventDeclarations> EventDeclarations
    for (EventHandlers<Event, Handlers>, Rest)
{
}
