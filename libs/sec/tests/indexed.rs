use futures_lite::future::{block_on, pending, poll_once};
use sec::orchestrator::{
    IndexedHandler, IndexedSchedule, ScopedDispatch, ScopedFuture, ScopedStorage,
};
use sec::{AsyncComponent, Components, Error, Mut, Result, World};
use std::pin::pin;

struct Counter(u32);

async fn increment(mut counter: Mut<'_, Counter>) -> Result<Option<i64>> {
    counter.0 += 1;
    Ok(Some(7))
}

async fn finish(mut counter: Mut<'_, Counter>) -> Result<()> {
    counter.0 *= 2;
    Ok(())
}

type Scoped = for<'a> fn(ScopedStorage<'a>, &'a mut u32) -> ScopedFuture<'a, ()>;

fn scoped<'a>(storage: ScopedStorage<'a>, value: &'a mut u32) -> ScopedFuture<'a, ()> {
    storage.store(async move {
        *value += 1;
        pending::<()>().await;
    })
}

#[test]
fn indexed_events_keep_followups_and_scoped_cancellation() -> Result<()> {
    let mut schedule = IndexedSchedule::<Scoped, bool>::new(8);
    schedule.components(1, true, (AsyncComponent::new(increment), ()))?;
    schedule.components(7, false, (AsyncComponent::new(finish), ()))?;
    schedule.scoped(3, scoped)?;
    assert!(matches!(
        schedule.scoped(1, scoped),
        Err(Error::DuplicateEventKey(1))
    ));
    assert!(matches!(
        schedule.scoped(8, scoped),
        Err(Error::InvalidEventKey(8))
    ));
    let schedule = schedule.compile();
    assert!(schedule.handler(u64::MAX).is_none());
    let Some(IndexedHandler::Components {
        dispatch,
        preparation: true,
    }) = schedule.handler(1)
    else {
        panic!("expected component dispatch");
    };
    let mut components = Components::default();
    let world = World::default();
    components.insert(Counter(2));
    block_on(dispatch.run(&mut components, &world))?;
    assert_eq!(components.read::<Counter>()?.0, 6);

    let Some(IndexedHandler::Scoped(handler)) = schedule.handler(3) else {
        panic!("expected scoped dispatch");
    };
    let mut storage = ScopedDispatch::default();
    let mut value = 0;
    for wanted in [1, 2] {
        {
            let mut future = pin!(handler(storage.begin(), &mut value));
            assert!(block_on(poll_once(future.as_mut())).is_none());
        }
        assert_eq!(value, wanted);
    }
    Ok(())
}
