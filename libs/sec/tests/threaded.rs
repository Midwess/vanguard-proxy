use futures_lite::future::{block_on, poll_once};
use sec::{Error, Mut, Read, Res, Result, ReturnValue, Returned, SharedComponents, orchestrator};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use sec::Orchestrator;
use std::rc::Rc;

async fn thread_local_task(value: u32) -> u32 {
    let value = Rc::new(value);
    tokio::task::yield_now().await;
    *value + 1
}

#[test]
fn one_slot_reuses_storage_for_non_send_tasks() {
    let scheduler = Orchestrator::start((), "sec-test", 1, 1, 1).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime.block_on(async {
        for value in 0..8 {
            assert_eq!(
                scheduler
                    .run_local(move || thread_local_task(value))
                    .await
                    .unwrap(),
                value + 1
            );
        }
    });
}

#[derive(PartialEq)]
enum Event {
    Start,
    Next,
}
#[derive(Default)]
struct Probe {
    entered: AtomicUsize,
    threads: Mutex<Vec<thread::ThreadId>>,
}

struct Left(usize);
struct Right(usize);

fn rendezvous(probe: &Probe) {
    probe.threads.lock().unwrap().push(thread::current().id());
    probe.entered.fetch_add(1, Ordering::SeqCst);
    let until = Instant::now() + Duration::from_secs(5);
    // No await or yield. A single executor polling both futures cannot pass.
    while probe.entered.load(Ordering::SeqCst) < 2 {
        assert!(Instant::now() < until, "expected another SEC thread");
        std::hint::spin_loop();
    }
}

async fn first(mut left: Mut<'_, Left>, probe: Res<'_, Arc<Probe>>) -> Result<()> {
    let owner = Rc::new(thread::current().id());
    rendezvous(&probe);
    tokio::task::yield_now().await;
    assert_eq!(*owner, thread::current().id());
    left.0 = 1;
    Ok(())
}
async fn second(mut right: Mut<'_, Right>, probe: Res<'_, Arc<Probe>>) -> Result<()> {
    rendezvous(&probe);
    right.0 += 2;
    Ok(())
}
async fn inspect(left: Read<'_, Left>, mut right: Mut<'_, Right>) -> Result<Option<Event>> {
    assert_eq!((left.0, right.0), (1, 2));
    right.0 += left.0;
    Ok(Some(Event::Next))
}

struct Reply(usize);
impl ReturnValue for Reply {
    type Error = Error;
}
async fn finish(right: Read<'_, Right>) -> Result<Reply> {
    Ok(Reply(right.0))
}

#[test]
fn one_schedule_runs_cpu_handlers_in_parallel_then_a_conflicting_reader() -> Result<()> {
    let schedule = Orchestrator::with_threads(
        orchestrator! {
            on Event::Start { parallel { async first; async second; async inspect; } }
            on Event::Next { async finish; }
        },
        2,
    )?;
    let mut entity = SharedComponents::default();
    entity.insert(Left(0));
    entity.insert(Right(0));
    entity.insert(Returned::<Reply>::default());
    let probe = Arc::new(Probe::default());
    entity.insert_resource(probe.clone());
    let entity = Arc::new(entity);
    block_on(async {
        schedule.dispatch(&Event::Start, &entity).await?;
        {
            let ids = probe.threads.lock().unwrap();
            assert_eq!(ids.len(), 2);
            assert_ne!(ids[0], ids[1]);
        }
        assert_eq!(
            entity.write::<Returned<Reply>>().await?.take().unwrap()?.0,
            3
        );
        Ok(())
    })
}

async fn increment(mut left: Mut<'_, Left>) -> Result<()> {
    let previous = left.0;
    tokio::task::yield_now().await;
    left.0 = previous + 1;
    Ok(())
}

#[test]
fn overlapping_dispatches_serialize_only_the_shared_instance() -> Result<()> {
    let schedule = Orchestrator::with_threads(
        orchestrator! {
            on Event::Start { async increment; }
        },
        4,
    )?;
    let mut entity = SharedComponents::default();
    entity.insert(Left(0));
    let entity = Arc::new(entity);
    block_on(async {
        for _ in 0..128 {
            let (a, b) = tokio::join!(
                schedule.dispatch(&Event::Start, &entity),
                schedule.dispatch(&Event::Start, &entity)
            );
            a?;
            b?;
        }
        assert_eq!(entity.read::<Left>().await?.0, 256);
        Ok(())
    })
}

async fn parked(
    mut left: Mut<'_, Left>,
    ready: Res<'_, std::sync::mpsc::Sender<()>>,
) -> Result<()> {
    left.0 += 1;
    ready.send(()).unwrap();
    std::future::pending().await
}
#[test]
fn dropping_dispatch_releases_pending_borrows_and_keeps_threads_live() -> Result<()> {
    let schedule = Orchestrator::with_threads(
        orchestrator! {
            on Event::Start { async parked; }
            on Event::Next { async increment; }
        },
        2,
    )?;
    let mut entity = SharedComponents::default();
    let (ready, wait) = std::sync::mpsc::channel::<()>();
    entity.insert_resource(ready);
    entity.insert(Left(0));
    let entity = Arc::new(entity);
    {
        let mut dispatch = std::pin::pin!(schedule.dispatch(&Event::Start, &entity));
        assert!(block_on(poll_once(dispatch.as_mut())).is_none());
        wait.recv_timeout(Duration::from_secs(5)).unwrap();
    }
    block_on(schedule.dispatch(&Event::Next, &entity))?;
    assert_eq!(block_on(entity.read::<Left>())?.0, 2);
    Ok(())
}

async fn conflict(_: Mut<'_, Left>, _: Read<'_, Left>) -> Result<()> {
    Ok(())
}

#[test]
fn invalid_limits_and_aliases_fail_before_launch() {
    assert!(matches!(
        Orchestrator::with_threads((), 0),
        Err(Error::InvalidPoolLimits)
    ));
    assert!(matches!(
        Orchestrator::with_threads(
            orchestrator! {
                on Event::Start { async conflict; }
            },
            2
        ),
        Err(Error::ConflictingAccess)
    ));
}

#[test]
fn cancellation_before_admission_skips_local_work() -> Result<()> {
    let schedule = Orchestrator::start((), "bounded", 1, 1, 1)?;
    let (started, wait) = std::sync::mpsc::channel();
    let count = Arc::new(AtomicUsize::new(0));
    {
        let mut first = std::pin::pin!(schedule.run_local(move || async move {
            started.send(()).unwrap();
            std::future::pending::<()>().await;
        }));
        assert!(block_on(poll_once(first.as_mut())).is_none());
        wait.recv_timeout(Duration::from_secs(5)).unwrap();
        {
            let observed = count.clone();
            let mut second = std::pin::pin!(schedule.run_local(move || async move {
                observed.fetch_add(1, Ordering::SeqCst);
            }));
            assert!(block_on(poll_once(second.as_mut())).is_none());
        }
    }
    block_on(schedule.run_local(|| async {}))?;
    assert_eq!(count.load(Ordering::SeqCst), 0);
    Ok(())
}

#[derive(Default)]
struct Failure {
    started: tokio::sync::Notify,
    dropped: AtomicUsize,
}

struct OnDrop<'a>(&'a Failure);
impl Drop for OnDrop<'_> {
    fn drop(&mut self) {
        self.0.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

async fn pending_writer(_: Mut<'_, Left>, failure: Res<'_, Arc<Failure>>) -> Result<()> {
    let _guard = OnDrop(&failure);
    failure.started.notify_one();
    std::future::pending().await
}

async fn fail(failure: Res<'_, Arc<Failure>>) -> Result<()> {
    failure.started.notified().await;
    Err(Error::DuplicateReturn)
}

#[test]
fn error_drains_siblings_before_reply_and_skips_later_steps() -> Result<()> {
    let schedule = Orchestrator::with_threads(
        orchestrator! {
            on Event::Start { parallel { async pending_writer; async fail; } async increment; }
            on Event::Next { async increment; }
        },
        2,
    )?;
    let failure = Arc::new(Failure::default());
    let mut entity = SharedComponents::default();
    entity.insert_resource(failure.clone());
    entity.insert(Left(0));
    let entity = Arc::new(entity);
    for _ in 0..16 {
        assert!(matches!(
            block_on(schedule.dispatch(&Event::Start, &entity)),
            Err(Error::DuplicateReturn)
        ));
    }
    assert_eq!(failure.dropped.load(Ordering::SeqCst), 16);
    block_on(schedule.dispatch(&Event::Next, &entity))?;
    assert_eq!(block_on(entity.read::<Left>())?.0, 1);
    Ok(())
}

async fn record(ids: Read<'_, Mutex<Vec<thread::ThreadId>>>) -> Result<()> {
    ids.lock().unwrap().push(thread::current().id());
    Ok(())
}

#[test]
fn serial_continuations_stay_on_one_worker_and_reuse_the_configured_threads() -> Result<()> {
    let schedule = Orchestrator::with_threads(
        orchestrator! {
            on Event::Start { async record; async record; async record; }
        },
        2,
    )?;
    let mut entity = SharedComponents::default();
    entity.insert(Mutex::new(Vec::<thread::ThreadId>::new()));
    let entity = Arc::new(entity);
    for _ in 0..32 {
        block_on(schedule.dispatch(&Event::Start, &entity))?;
    }
    let ids = block_on(entity.read::<Mutex<Vec<thread::ThreadId>>>())?;
    let ids = ids.lock().unwrap();
    assert_eq!(ids.len(), 96);
    assert!(
        ids.as_chunks::<3>()
            .0
            .iter()
            .all(|group| group[0] == group[1] && group[1] == group[2])
    );
    assert!(ids.iter().collect::<std::collections::HashSet<_>>().len() <= 2);
    assert!(!ids.contains(&thread::current().id()));
    Ok(())
}

async fn read_twice(
    a: Read<'_, Left>,
    b: Read<'_, Left>,
    probe: Res<'_, Arc<Probe>>,
) -> Result<()> {
    assert!(std::ptr::eq(&*a, &*b));
    rendezvous(&probe);
    Ok(())
}

#[test]
fn readers_overlap_and_duplicate_reads_share_a_guard() -> Result<()> {
    let schedule = Orchestrator::with_threads(
        orchestrator! {
            on Event::Start { parallel { async read_twice; async read_twice; } }
        },
        2,
    )?;
    let mut entity = SharedComponents::default();
    entity.insert_resource(Arc::new(Probe::default()));
    entity.insert(Left(0));
    block_on(schedule.dispatch(&Event::Start, &Arc::new(entity)))
}

#[test]
fn independent_entities_do_not_serialize_writers_of_the_same_type() -> Result<()> {
    let schedule = Orchestrator::with_threads(
        orchestrator! {
            on Event::Start { async first; }
        },
        2,
    )?;
    let probe = Arc::new(Probe::default());
    let make = || {
        let mut entity = SharedComponents::default();
        entity.insert_resource(probe.clone());
        entity.insert(Left(0));
        Arc::new(entity)
    };
    let (a, b) = (make(), make());
    block_on(async {
        let (a, b) = tokio::join!(
            schedule.dispatch(&Event::Start, &a),
            schedule.dispatch(&Event::Start, &b)
        );
        a?;
        b
    })
}

async fn forward(mut left: Mut<'_, Left>, mut right: Mut<'_, Right>) -> Result<()> {
    left.0 += 1;
    tokio::task::yield_now().await;
    right.0 += 1;
    Ok(())
}
async fn reverse(right: Mut<'_, Right>, left: Mut<'_, Left>) -> Result<()> {
    forward(left, right).await
}
#[test]
fn concurrent_dispatches_with_reversed_arguments_make_progress() -> Result<()> {
    let schedule = Orchestrator::with_threads(
        orchestrator! {
            on Event::Start { async forward; }
            on Event::Next { async reverse; }
        },
        2,
    )?;
    let mut entity = SharedComponents::default();
    entity.insert(Left(0));
    entity.insert(Right(0));
    let entity = Arc::new(entity);
    block_on(async {
        for _ in 0..64 {
            let (a, b) = tokio::join!(
                schedule.dispatch(&Event::Start, &entity),
                schedule.dispatch(&Event::Next, &entity)
            );
            a?;
            b?;
        }
        assert_eq!(entity.read::<Left>().await?.0, 128);
        assert_eq!(entity.read::<Right>().await?.0, 128);
        Ok(())
    })
}

// A barrier across non-yielding polls proves simultaneous thread ownership.
// The OS may time-slice these threads on a machine with fewer than 24 CPUs.
#[test]
fn one_schedule_can_use_twenty_four_workers_for_one_event() -> Result<()> {
    use std::sync::Condvar;
    #[derive(Default)]
    struct Gate {
        arrivals: Mutex<std::collections::HashSet<thread::ThreadId>>,
        ready: Condvar,
    }
    async fn arrive(gate: Res<'_, Arc<Gate>>) -> Result<()> {
        let mut arrivals = gate.arrivals.lock().unwrap();
        arrivals.insert(thread::current().id());
        if arrivals.len() == 24 {
            gate.ready.notify_all();
        } else {
            let (arrivals, _) = gate
                .ready
                .wait_timeout_while(arrivals, Duration::from_secs(10), |ids| ids.len() < 24)
                .unwrap();
            if arrivals.len() != 24 {
                return Err(Error::Io(std::io::ErrorKind::TimedOut.into()));
            }
        }
        Ok(())
    }
    let schedule = Orchestrator::with_threads(
        orchestrator! {
            on Event::Start { parallel {
                async arrive; async arrive; async arrive; async arrive; async arrive; async arrive;
                async arrive; async arrive; async arrive; async arrive; async arrive; async arrive;
                async arrive; async arrive; async arrive; async arrive; async arrive; async arrive;
                async arrive; async arrive; async arrive; async arrive; async arrive; async arrive;
            } }
        },
        24,
    )?;
    let gate = Arc::new(Gate::default());
    let mut entity = SharedComponents::default();
    entity.insert_resource(gate.clone());
    block_on(schedule.dispatch(&Event::Start, &Arc::new(entity)))?;
    assert_eq!(gate.arrivals.lock().unwrap().len(), 24);
    Ok(())
}
