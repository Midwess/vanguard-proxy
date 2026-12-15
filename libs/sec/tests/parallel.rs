use futures_lite::future::{block_on, poll_once};
use sec::{
    Components, HandlerPolling, Mut, Orchestrator, Read, Result, ReturnValue, Returned, World,
    orchestrator,
};
use std::{cell::RefCell, pin::pin, rc::Rc};
use tokio::sync::Notify;

#[derive(PartialEq)]
enum Event {
    Start,
    Finished,
}

struct Counter(u8);
struct Independent(u8);
struct Gate(Rc<Notify>);
struct Visits(Rc<RefCell<Vec<&'static str>>>);

async fn update(
    mut counter: Mut<'_, Counter>,
    gate: Read<'_, Gate>,
    visits: Read<'_, Visits>,
) -> Result<Option<Event>> {
    visits.0.borrow_mut().push("start");
    gate.0.notified().await;
    counter.0 = 1;
    visits.0.borrow_mut().push("finish");
    Ok(Some(Event::Finished))
}

async fn independent(mut count: Mut<'_, Independent>, visits: Read<'_, Visits>) -> Result<()> {
    count.0 += 1;
    visits.0.borrow_mut().push("independent");
    Ok(())
}

async fn inspect(counter: Read<'_, Counter>, visits: Read<'_, Visits>) -> Result<()> {
    assert_eq!(counter.0, 1);
    visits.0.borrow_mut().push("read");
    Ok(())
}

async fn finished(counter: Read<'_, Counter>, visits: Read<'_, Visits>) -> Result<()> {
    assert_eq!(counter.0, 1);
    visits.0.borrow_mut().push("event");
    Ok(())
}

#[test]
fn disjoint_access_runs_while_a_conflicting_reader_waits() -> Result<()> {
    let schedule = Orchestrator::new(orchestrator! {
        on Event::Start { parallel { async update; async independent; async inspect; } }
        on Event::Finished { async finished; }
    })?;
    let world = World::default();

    for polling in [
        HandlerPolling::Auto,
        HandlerPolling::Scan,
        HandlerPolling::Growable,
        HandlerPolling::Bounded,
    ] {
        let gate = Rc::new(Notify::new());
        let visits = Rc::new(RefCell::new(Vec::new()));
        let mut components = Components::default();
        components.insert_bundle((
            Counter(0),
            Independent(0),
            Gate(Rc::clone(&gate)),
            Visits(Rc::clone(&visits)),
        ));
        {
            let mut dispatch = pin!(schedule.dispatch_with_polling(
                &Event::Start,
                &mut components,
                &world,
                polling
            ));
            assert!(block_on(poll_once(dispatch.as_mut())).is_none());
            assert_eq!(&*visits.borrow(), &["start", "independent"]);
            gate.notify_one();
            block_on(dispatch)?;
        }
        let visits = visits.borrow();
        assert_eq!(&visits[..3], &["start", "independent", "finish"]);
        assert!(visits[3..].contains(&"read"));
        assert!(visits[3..].contains(&"event"));
        assert_eq!(components.read::<Independent>()?.0, 1);
    }
    Ok(())
}

#[test]
fn handler_returns_belong_to_their_dispatch_components() -> Result<()> {
    struct Reply(u8);
    impl ReturnValue for Reply {
        type Error = sec::Error;
    }

    async fn reply(gate: Read<'_, Gate>, counter: Read<'_, Counter>) -> Result<Reply> {
        gate.0.notified().await;
        Ok(Reply(counter.0))
    }

    let schedule = Orchestrator::new(orchestrator! {
        on Event::Start { async reply; }
    })?;
    let world = World::default();
    let make_components = |gate, value| {
        let mut components = Components::default();
        components.insert_bundle((Gate(gate), Counter(value), Returned::<Reply>::default()));
        components
    };
    let mut first = make_components(Rc::new(Notify::new()), 1);
    let second_gate = Rc::new(Notify::new());
    let mut second = make_components(Rc::clone(&second_gate), 2);

    {
        let mut pending = pin!(schedule.dispatch(&Event::Start, &mut first, &world));
        assert!(block_on(poll_once(pending.as_mut())).is_none());
        second_gate.notify_one();
        block_on(schedule.dispatch(&Event::Start, &mut second, &world))?;
        assert_eq!(second.write::<Returned<Reply>>()?.take().unwrap()?.0, 2);
        assert!(block_on(poll_once(pending.as_mut())).is_none());
    }
    assert!(first.write::<Returned<Reply>>()?.take().is_none());
    Ok(())
}
