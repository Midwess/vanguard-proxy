//! Measure the outer queue separately from the indexed SEC handler it drives.
use futures_lite::future::{block_on, poll_once};
use futures_util::{StreamExt, stream::FuturesUnordered};
use sec::{
    AsyncComponent, Components, Mut, Read, Result, World,
    orchestrator::{DispatchQueue, IndexedHandler, IndexedOrchestrator, IndexedSchedule},
};
use std::{future::Future, hint::black_box, pin::pin, rc::Rc, time::Instant};
use tokio::sync::Notify;

struct Source {
    bytes: [u8; 64],
    gate: Option<Rc<Notify>>,
}

struct Destination {
    bytes: [u8; 64],
    hits: usize,
}

async fn read(src: Read<'_, Source>, mut dst: Mut<'_, Destination>) -> Result<()> {
    if let Some(gate) = &src.gate {
        gate.notified().await;
    }
    dst.bytes.copy_from_slice(black_box(&src.bytes));
    dst.hits += 1;
    black_box(&dst.bytes);
    Ok(())
}

#[derive(Default)]
struct Job {
    components: Components,
    world: World,
}

async fn run(schedule: &IndexedOrchestrator<(), ()>, mut job: Box<Job>) -> Box<Job> {
    let Some(IndexedHandler::Components { dispatch, .. }) = schedule.handler(black_box(0)) else {
        unreachable!()
    };
    dispatch.run(&mut job.components, &job.world).await.unwrap();
    job
}

async fn finish<T>(future: impl Future<Output = T>, gate: Option<&Notify>) -> T {
    let mut future = pin!(future);
    if let Some(gate) = gate {
        assert!(poll_once(future.as_mut()).await.is_none());
        gate.notify_one();
    }
    future.await
}

fn make_job(gate: &Option<Rc<Notify>>) -> Box<Job> {
    let mut job = Box::<Job>::default();
    job.components.insert_bundle((
        Source {
            bytes: [73; 64],
            gate: gate.clone(),
        },
        Destination {
            bytes: [0; 64],
            hits: 0,
        },
    ));
    job
}

async fn concurrent(
    schedule: &IndexedOrchestrator<(), ()>,
    gate: &Option<Rc<Notify>>,
    width: usize,
) {
    let mut jobs: Vec<_> = (0..width).map(|_| make_job(gate)).collect();
    let mut unordered = FuturesUnordered::new();
    let mut reusable = DispatchQueue::new();
    let mut expected = 0;
    let blocked = gate.is_some();
    for trial in 0..=7 {
        for pass in 0..2 {
            let reuse = (trial + pass) % 2 == 0;
            let start = Instant::now();
            for _ in 0..CALLS / width {
                for job in jobs.drain(..) {
                    let work = run(schedule, job);
                    if reuse {
                        reusable.push_concurrent(work);
                    } else {
                        unordered.push(work);
                    }
                }
                if let Some(gate) = gate {
                    if reuse {
                        assert!(reusable.poll_once().await.is_none());
                    } else {
                        assert!(poll_once(unordered.next()).await.is_none());
                    }
                    gate.notify_waiters();
                }
                for _ in 0..width {
                    let next = if reuse {
                        reusable.next().await
                    } else {
                        unordered.next().await
                    };
                    jobs.push(next.unwrap());
                }
            }
            let ns = start.elapsed().as_nanos() as f64 / CALLS as f64;
            expected += CALLS / width;
            for job in &jobs {
                let dst = job.components.read::<Destination>().unwrap();
                assert_eq!(dst.hits, expected);
                assert_eq!(dst.bytes, [73; 64]);
            }
            if trial > 0 {
                let name = if reuse { "concurrent" } else { "unordered" };
                println!("{blocked},{trial},{name}-{width},{CALLS},{ns:.2}");
            }
        }
    }
}

const CALLS: usize = 50_000;

fn main() -> Result<()> {
    let mut indexed = IndexedSchedule::<(), ()>::new(1);
    indexed.components(0, (), (AsyncComponent::new(read), ()))?;
    let schedule = indexed.compile();
    println!("blocked,trial,queue,calls,ns_per_call");
    for blocked in [false, true] {
        let gate = blocked.then(|| Rc::new(Notify::new()));
        let mut job = make_job(&gate);
        let mut unordered = FuturesUnordered::new();
        let mut reusable = DispatchQueue::new();
        let mut expected = 0;
        block_on(async {
            // Warm each path, then rotate which path runs first.
            for trial in 0..=7 {
                for index in 0..3 {
                    let variant = (trial + index) % 3;
                    let start = Instant::now();
                    for _ in 0..CALLS {
                        let work = run(&schedule, job);
                        job = match variant {
                            0 => finish(work, gate.as_deref()).await,
                            1 => {
                                unordered.push(work);
                                finish(unordered.next(), gate.as_deref()).await.unwrap()
                            }
                            _ => {
                                reusable.push(work);
                                finish(reusable.next(), gate.as_deref()).await.unwrap()
                            }
                        };
                    }
                    let ns = start.elapsed().as_nanos() as f64 / CALLS as f64;
                    expected += CALLS;
                    let dst = job.components.read::<Destination>().unwrap();
                    assert_eq!(dst.hits, expected);
                    assert_eq!(dst.bytes, [73; 64]);
                    if trial > 0 {
                        let name = ["direct", "unordered", "reusable"][variant];
                        println!("{blocked},{trial},{name},{CALLS},{ns:.2}");
                    }
                }
            }
        });
        for width in [2, 8] {
            block_on(concurrent(&schedule, &gate, width));
        }
    }
    Ok(())
}
