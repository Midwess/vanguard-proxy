use futures_lite::future::block_on;
use sec::{Components, Flow, Mut, Orchestrator, World, orchestrator};

#[derive(PartialEq)]
enum Phase {
    Access,
}

#[derive(Default)]
struct Trace(Vec<&'static str>);

async fn allow(mut trace: Mut<'_, Trace>) -> sec::Result<Flow> {
    trace.0.push("allow");
    Ok(Flow::Continue)
}

async fn deny(mut trace: Mut<'_, Trace>) -> sec::Result<Flow> {
    trace.0.push("deny");
    Ok(Flow::Stop)
}

async fn after(mut trace: Mut<'_, Trace>) -> sec::Result<()> {
    trace.0.push("after");
    Ok(())
}

fn trace(components: &Components) -> sec::Result<Vec<&'static str>> {
    Ok(components.read::<Trace>()?.0.clone())
}

#[test]
fn continue_runs_the_next_handler() -> sec::Result<()> {
    let schedule = Orchestrator::new(orchestrator! {
        on Phase::Access { async allow; async after; }
    })?;
    let mut components = Components::default();
    components.insert(Trace::default());

    block_on(schedule.dispatch(&Phase::Access, &mut components, &World::default()))?;
    assert_eq!(trace(&components)?, ["allow", "after"]);
    Ok(())
}

#[test]
fn stop_ends_the_dispatch_without_an_error() -> sec::Result<()> {
    let schedule = Orchestrator::new(orchestrator! {
        on Phase::Access { async allow; async deny; async after; }
    })?;
    let mut components = Components::default();
    components.insert(Trace::default());

    block_on(schedule.dispatch(&Phase::Access, &mut components, &World::default()))?;
    assert_eq!(trace(&components)?, ["allow", "deny"]);
    Ok(())
}

#[test]
fn stop_skips_later_blocks_for_the_same_event() -> sec::Result<()> {
    let schedule = Orchestrator::new(orchestrator! {
        on Phase::Access { async deny; }
        on Phase::Access { async after; }
    })?;
    let mut components = Components::default();
    components.insert(Trace::default());

    block_on(schedule.dispatch(&Phase::Access, &mut components, &World::default()))?;
    assert_eq!(trace(&components)?, ["deny"]);
    Ok(())
}

#[test]
fn a_stopped_schedule_runs_again_on_the_next_dispatch() -> sec::Result<()> {
    let schedule = Orchestrator::new(orchestrator! {
        on Phase::Access { async deny; async after; }
    })?;
    let world = World::default();
    let mut components = Components::default();
    components.insert(Trace::default());

    block_on(schedule.dispatch(&Phase::Access, &mut components, &world))?;
    block_on(schedule.dispatch(&Phase::Access, &mut components, &world))?;
    assert_eq!(trace(&components)?, ["deny", "deny"]);
    Ok(())
}

mod across_handlers {
    use super::*;
    use futures_lite::future::yield_now;
    use std::cell::RefCell;

    #[derive(PartialEq)]
    enum Event {
        Access,
        Audit,
    }

    /// Shared through `Read`, so parallel handlers do not conflict on it.
    #[derive(Default)]
    struct Log(RefCell<Vec<&'static str>>);

    impl Log {
        fn push(&self, entry: &'static str) {
            self.0.borrow_mut().push(entry);
        }
    }

    async fn deny(log: sec::Read<'_, Log>) -> sec::Result<Flow> {
        log.push("deny");
        Ok(Flow::Stop)
    }

    async fn slow(log: sec::Read<'_, Log>) -> sec::Result<()> {
        log.push("slow started");
        for _ in 0..3 {
            yield_now().await;
        }
        log.push("slow finished");
        Ok(())
    }

    async fn after(log: sec::Read<'_, Log>) -> sec::Result<()> {
        log.push("after");
        Ok(())
    }

    async fn emit_audit(log: sec::Read<'_, Log>) -> sec::Result<Option<Event>> {
        log.push("emit audit");
        Ok(Some(Event::Audit))
    }

    async fn audit(log: sec::Read<'_, Log>) -> sec::Result<()> {
        log.push("audit");
        Ok(())
    }

    fn entries(components: &Components) -> sec::Result<Vec<&'static str>> {
        Ok(components.read::<Log>()?.0.borrow().clone())
    }

    fn dispatch(schedule: &Orchestrator) -> sec::Result<Vec<&'static str>> {
        let mut components = Components::default();
        components.insert(Log::default());
        block_on(schedule.dispatch(&Event::Access, &mut components, &World::default()))?;
        entries(&components)
    }

    #[test]
    fn stop_in_a_parallel_group_drops_running_siblings_and_later_steps() -> sec::Result<()> {
        let schedule = Orchestrator::new(orchestrator! {
            on Event::Access { parallel { async slow; async deny; } async after; }
        })?;
        let log = dispatch(&schedule)?;
        assert!(log.contains(&"deny"));
        assert!(
            !log.contains(&"slow finished"),
            "sibling kept running: {log:?}"
        );
        assert!(!log.contains(&"after"), "a later step ran: {log:?}");
        Ok(())
    }

    #[test]
    fn no_follow_up_event_runs_after_a_stop() -> sec::Result<()> {
        let schedule = Orchestrator::new(orchestrator! {
            on Event::Access { async deny; async emit_audit; }
            on Event::Audit { async audit; }
        })?;
        assert_eq!(dispatch(&schedule)?, ["deny"]);
        Ok(())
    }

    #[test]
    fn stop_discards_follow_ups_that_have_not_started() -> sec::Result<()> {
        let schedule = Orchestrator::new(orchestrator! {
            on Event::Access { parallel { async slow; async emit_audit; } async deny; async after; }
            on Event::Audit { async slow; async audit; }
        })?;
        let log = dispatch(&schedule)?;
        assert!(log.contains(&"deny"), "{log:?}");
        assert!(!log.contains(&"after"), "{log:?}");
        assert!(
            !log.contains(&"audit"),
            "a follow-up ran after the stop: {log:?}"
        );
        Ok(())
    }
}
