// Adapted from Compallm SEC (9b9c92f8). Copyright 2026 The Compallm Contributors.
// Modified for Osant: yielded events removed. SPDX-License-Identifier: Elastic-2.0.

use super::{
    super::system::{SharedHandler, compile_shared},
    threaded::Plan,
};

use super::super::{AsyncComponent, EventDeclarations, EventHandlers, Parallel, system::Handler};
use super::system_schedule::{EventSchedule, SystemSchedule};
use crate::Result;
use std::{any::Any, ops::Range};

/// Event declarations that can be compiled into a schedule.
pub trait OrderedEvents: EventDeclarations + BuildSchedule {}

impl<T: EventDeclarations + BuildSchedule> OrderedEvents for T {}

pub trait BuildSchedule<S = SystemSchedule> {
    fn build(self, schedule: &mut S) -> Result<()>;
}

impl<S> BuildSchedule<S> for () {
    fn build(self, _: &mut S) -> Result<()> {
        Ok(())
    }
}

impl<E, H, Rest> BuildSchedule for (EventHandlers<E, H>, Rest)
where
    E: Any + PartialEq,
    H: HandlerList<SystemSchedule>,
    Rest: BuildSchedule,
{
    fn build(self, schedule: &mut SystemSchedule) -> Result<()> {
        let (event, handlers) = self.0.into_parts();
        let mut steps = Vec::new();
        let start = schedule.systems.len();
        handlers.build_steps(schedule, &mut steps)?;
        schedule.events.push(EventSchedule {
            matches: Box::new(move |candidate| candidate.downcast_ref::<E>() == Some(&event)),
            steps,
            can_emit: schedule.systems[start..]
                .iter()
                .any(|system| system.can_emit()),
        });
        self.1.build(schedule)
    }
}

trait HandlerList<S> {
    fn build_steps(self, schedule: &mut S, steps: &mut Vec<Range<usize>>) -> Result<()>;
    fn build_group(self, schedule: &mut S) -> Result<()>;
}

impl<S> HandlerList<S> for () {
    fn build_steps(self, _: &mut S, _: &mut Vec<Range<usize>>) -> Result<()> {
        Ok(())
    }

    fn build_group(self, _: &mut S) -> Result<()> {
        Ok(())
    }
}

impl<S: Count, H: HandlerConfig<S>, Rest: HandlerList<S>> HandlerList<S> for (H, Rest) {
    fn build_steps(self, schedule: &mut S, steps: &mut Vec<Range<usize>>) -> Result<()> {
        let start = schedule.count();
        self.0.build(schedule)?;
        steps.push(start..schedule.count());
        self.1.build_steps(schedule, steps)
    }

    fn build_group(self, schedule: &mut S) -> Result<()> {
        self.0.build(schedule)?;
        self.1.build_group(schedule)
    }
}

trait HandlerConfig<S> {
    fn build(self, schedule: &mut S) -> Result<()>;
}

impl<F: Handler<P> + 'static, P: 'static> HandlerConfig<SystemSchedule> for AsyncComponent<F, P> {
    fn build(self, schedule: &mut SystemSchedule) -> Result<()> {
        let (system, declared) = self.compile()?;
        schedule.push(system, declared);
        Ok(())
    }
}

impl<S, H: HandlerList<S>> HandlerConfig<S> for Parallel<H> {
    fn build(self, schedule: &mut S) -> Result<()> {
        self.0.build_group(schedule)
    }
}

trait Count {
    fn count(&self) -> usize;
}

impl Count for SystemSchedule {
    fn count(&self) -> usize {
        self.systems.len()
    }
}

impl Count for Plan {
    fn count(&self) -> usize {
        self.systems.len()
    }
}

impl<F: SharedHandler<P>, P: 'static> HandlerConfig<Plan> for AsyncComponent<F, P> {
    fn build(self, schedule: &mut Plan) -> Result<()> {
        schedule.systems.push(compile_shared(self)?);
        Ok(())
    }
}

impl<E, H, Rest> BuildSchedule<Plan> for (EventHandlers<E, H>, Rest)
where
    E: Any + PartialEq + Send + Sync,
    H: HandlerList<Plan>,
    Rest: BuildSchedule<Plan>,
{
    fn build(self, schedule: &mut Plan) -> Result<()> {
        let (event, handlers) = self.0.into_parts();
        let mut steps = Vec::new();
        handlers.build_steps(schedule, &mut steps)?;
        schedule.add_event(
            move |candidate| candidate.downcast_ref::<E>() == Some(&event),
            steps,
        );
        self.1.build(schedule)
    }
}
