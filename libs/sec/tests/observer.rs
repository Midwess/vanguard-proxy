// Adapted from Compallm SEC (9b9c92f8). Copyright 2026 The Compallm Contributors.
// Included in Osant's adaptation under Elastic-2.0.

use futures_lite::future::{block_on, poll_once, yield_now};
use sec::{Components, Mut, Orchestrator, Read, Res, Result, World, orchestrator};
use std::{future::pending, pin::pin};

#[derive(PartialEq)]
struct Ready;

struct Remaining(u32);
struct Observed(u32);
struct Increment(u32);

async fn observe(
    mut remaining: Mut<'_, Remaining>,
    observed: Read<'_, Observed>,
    increment: Res<'_, Increment>,
) -> Result<Option<Ready>> {
    if remaining.0 == 0 {
        return Ok(None);
    }
    assert_eq!(observed.0, (2 - remaining.0) * increment.0);
    yield_now().await;
    remaining.0 -= 1;
    Ok(Some(Ready))
}

async fn handle(mut observed: Mut<'_, Observed>, increment: Res<'_, Increment>) -> Result<()> {
    observed.0 += increment.0;
    Ok(())
}

#[test]
fn observer_borrows_only_its_parameters_and_releases_them_before_dispatch() -> Result<()> {
    let schedule = Orchestrator::new(orchestrator! {
        on Ready { async handle; }
    })?;
    let mut world = World::default();
    world.insert_resource(Increment(3));
    let mut components = Components::default();
    components.insert_bundle((Remaining(2), Observed(0)));
    block_on(schedule.run(&mut components, &world, observe))?;
    assert_eq!(components.read::<Observed>()?.0, 6);
    Ok(())
}

#[test]
fn dropping_a_suspended_observer_releases_its_component_access() -> Result<()> {
    async fn observe(mut remaining: Mut<'_, Remaining>) -> Result<Option<Ready>> {
        remaining.0 = 1;
        pending().await
    }

    let schedule = Orchestrator::new(orchestrator! {})?;
    let world = World::default();
    let mut components = Components::default();
    components.insert(Remaining(0));
    {
        let mut run = pin!(schedule.run(&mut components, &world, observe));
        assert!(block_on(poll_once(run.as_mut())).is_none());
    }
    assert_eq!(components.write::<Remaining>()?.0, 1);
    Ok(())
}

#[test]
fn conflicting_observer_parameters_are_rejected_before_running() -> Result<()> {
    async fn observe(_: Read<'_, Remaining>, _: Mut<'_, Remaining>) -> Result<Option<Ready>> {
        panic!("observer should be rejected before invocation");
    }

    let schedule = Orchestrator::new(orchestrator! {})?;
    let error =
        block_on(schedule.run(&mut Components::default(), &World::default(), observe)).unwrap_err();
    assert!(matches!(error, sec::Error::ConflictingAccess));
    Ok(())
}
