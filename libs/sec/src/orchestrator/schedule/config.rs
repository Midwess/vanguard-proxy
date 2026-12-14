use super::super::{AsyncComponent, EventDeclarations, EventHandlers, Parallel, system::Handler};
use super::system_schedule::{EventSchedule, SystemSchedule};
use crate::Result;
use std::{any::Any, ops::Range};

/// Event declarations that can be compiled into a schedule.
pub trait OrderedEvents: EventDeclarations + BuildSchedule {}

impl<T: EventDeclarations + BuildSchedule> OrderedEvents for T {}

pub trait BuildSchedule {
    fn build(self, schedule: &mut SystemSchedule) -> Result<()>;
}

impl BuildSchedule for () {
    fn build(self, _: &mut SystemSchedule) -> Result<()> {
        Ok(())
    }
}

impl<E, H, Rest> BuildSchedule for (EventHandlers<E, H>, Rest)
where
    E: Any + PartialEq,
    H: HandlerList,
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

trait HandlerList {
    fn build_steps(
        self,
        schedule: &mut SystemSchedule,
        steps: &mut Vec<Range<usize>>,
    ) -> Result<()>;
    fn build_group(self, schedule: &mut SystemSchedule) -> Result<()>;
}

impl HandlerList for () {
    fn build_steps(self, _: &mut SystemSchedule, _: &mut Vec<Range<usize>>) -> Result<()> {
        Ok(())
    }

    fn build_group(self, _: &mut SystemSchedule) -> Result<()> {
        Ok(())
    }
}

impl<H: HandlerConfig, Rest: HandlerList> HandlerList for (H, Rest) {
    fn build_steps(
        self,
        schedule: &mut SystemSchedule,
        steps: &mut Vec<Range<usize>>,
    ) -> Result<()> {
        let start = schedule.systems.len();
        self.0.build(schedule)?;
        steps.push(start..schedule.systems.len());
        self.1.build_steps(schedule, steps)
    }

    fn build_group(self, schedule: &mut SystemSchedule) -> Result<()> {
        self.0.build(schedule)?;
        self.1.build_group(schedule)
    }
}

trait HandlerConfig {
    fn build(self, schedule: &mut SystemSchedule) -> Result<()>;
}

impl<F: Handler<P> + 'static, P: 'static> HandlerConfig for AsyncComponent<F, P> {
    fn build(self, schedule: &mut SystemSchedule) -> Result<()> {
        let (system, declared) = self.compile()?;
        schedule.push(system, declared);
        Ok(())
    }
}

impl<H: HandlerList> HandlerConfig for Parallel<H> {
    fn build(self, schedule: &mut SystemSchedule) -> Result<()> {
        self.0.build_group(schedule)
    }
}
