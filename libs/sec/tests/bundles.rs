use futures_lite::future::block_on;
use sec::{Components, Mut, Orchestrator, Read, World, orchestrator};
use std::{cell::Cell, rc::Rc};

#[derive(PartialEq)]
struct Run;

/// Counts drops so the test can see every slot of a bundle is released exactly once.
struct Tracked(Rc<Cell<usize>>);

impl Drop for Tracked {
    fn drop(&mut self) {
        self.0.set(self.0.get() + 1);
    }
}

struct First(u8);
struct Last(u8);

async fn read_both(first: Read<'_, First>, mut last: Mut<'_, Last>) -> sec::Result<()> {
    last.0 += first.0;
    Ok(())
}

#[test]
fn a_twelve_component_bundle_is_readable_and_drops_every_component() -> sec::Result<()> {
    let drops = Rc::new(Cell::new(0));
    let tracked = || Tracked(Rc::clone(&drops));
    {
        let mut components = Components::default();
        components.insert_bundle((
            First(2),
            tracked(),
            1_u8,
            2_u16,
            3_u32,
            4_u64,
            5_i8,
            6_i16,
            7_i32,
            8_i64,
            'x',
            Last(40),
        ));
        let schedule = Orchestrator::new(orchestrator! { on Run { async read_both; } })?;
        block_on(schedule.dispatch(&Run, &mut components, &World::default()))?;
        assert_eq!(components.read::<Last>()?.0, 42);
        assert_eq!(*components.read::<i64>()?, 8);
        assert_eq!(drops.get(), 0);
    }
    assert_eq!(drops.get(), 1);
    Ok(())
}
