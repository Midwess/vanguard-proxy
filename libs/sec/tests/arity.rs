//! Vanguard: handlers with 10 and 11 parameters, mixing components and resources.

use futures_lite::future::block_on;
use sec::{Components, Flow, Mut, Orchestrator, Read, Res, World, orchestrator};
use std::cell::Cell;

#[derive(PartialEq)]
enum Phase {
    Access,
}

#[derive(Default)]
struct Sum(u32);
struct C1(u32);
struct C2(u32);
struct C3(u32);
struct C4(u32);
struct R1(u32);
struct R2(u32);
struct R3(u32);
struct R4(u32);
struct R5(u32);
struct R6(Cell<u32>);

#[allow(clippy::too_many_arguments)]
async fn eleven(
    mut sum: Mut<'_, Sum>,
    c1: Read<'_, C1>,
    c2: Read<'_, C2>,
    c3: Read<'_, C3>,
    c4: Read<'_, C4>,
    r1: Res<'_, R1>,
    r2: Res<'_, R2>,
    r3: Res<'_, R3>,
    r4: Res<'_, R4>,
    r5: Res<'_, R5>,
    r6: Res<'_, R6>,
) -> sec::Result<Flow> {
    // Awaiting keeps every parameter alive across a suspension point, as handlers do.
    futures_lite::future::yield_now().await;
    r6.0.set(r6.0.get() + 1);
    sum.0 = c1.0 + c2.0 + c3.0 + c4.0 + r1.0 + r2.0 + r3.0 + r4.0 + r5.0 + r6.0.get();
    Ok(Flow::Continue)
}

#[allow(clippy::too_many_arguments)]
async fn ten(
    mut sum: Mut<'_, Sum>,
    c1: Read<'_, C1>,
    c2: Read<'_, C2>,
    c3: Read<'_, C3>,
    c4: Read<'_, C4>,
    r1: Res<'_, R1>,
    r2: Res<'_, R2>,
    r3: Res<'_, R3>,
    r4: Res<'_, R4>,
    r5: Res<'_, R5>,
) -> sec::Result<()> {
    sum.0 += c1.0 + c2.0 + c3.0 + c4.0 + r1.0 + r2.0 + r3.0 + r4.0 + r5.0;
    Ok(())
}

#[test]
fn handlers_take_up_to_eleven_parameters() -> sec::Result<()> {
    let schedule = Orchestrator::new(orchestrator! {
        on Phase::Access { async eleven; async ten; }
    })?;
    let mut world = World::default();
    world.insert_resource(R1(10));
    world.insert_resource(R2(20));
    world.insert_resource(R3(30));
    world.insert_resource(R4(40));
    world.insert_resource(R5(50));
    world.insert_resource(R6(Cell::new(0)));
    let mut components = Components::default();
    components.insert_bundle((Sum::default(), C1(1), C2(2), C3(3), C4(4)));

    block_on(schedule.dispatch(&Phase::Access, &mut components, &world))?;
    // 160 from the first handler (the sixth resource counts 1), 160 more from the second.
    assert_eq!(components.read::<Sum>()?.0, 161 + 160);
    Ok(())
}
