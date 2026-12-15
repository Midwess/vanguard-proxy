//! Time complete SEC events from an external caller, excluding thread startup.
//! No sandbox, guest IPC or Sentry handlers participate in this diagnostic.
use futures_lite::future::block_on;
use sec::{Components, Orchestrator, Read, Result, SharedComponents, World, orchestrator};
use std::{
    hint::black_box,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Instant,
};

#[derive(Clone, Copy, Debug, PartialEq)]
enum Event {
    One,
    Four,
}

struct Work {
    rounds: usize,
    completed: AtomicUsize,
}

async fn calculate(work: Read<'_, Work>) -> Result<()> {
    let mut n = black_box(0x45d9f3bu64);
    for _ in 0..work.rounds {
        n ^= n << 13;
        n ^= n >> 7;
        n ^= n << 17;
    }
    black_box(n);
    work.completed.fetch_add(1, Ordering::Relaxed);
    Ok(())
}

fn measure(workers: usize, event: Event, rounds: usize) -> Result<()> {
    let schedule = orchestrator! {
        on Event::One { async calculate; }
        on Event::Four { parallel {
            async calculate; async calculate; async calculate; async calculate;
        } }
    };
    let work = Work {
        rounds,
        completed: AtomicUsize::new(0),
    };
    let mut samples = vec![0u128; 1000];
    let expected = (100 + samples.len()) * if event == Event::Four { 4 } else { 1 };
    if workers == 0 {
        let sec = Orchestrator::new(schedule)?;
        let world = World::default();
        let mut entity = Components::default();
        entity.insert(work);
        time(&mut samples, || {
            block_on(sec.dispatch(&event, &mut entity, &world))
        })?;
        assert_eq!(
            entity.read::<Work>()?.completed.load(Ordering::Relaxed),
            expected
        );
    } else {
        let sec = Orchestrator::with_threads(schedule, workers)?;
        let mut entity = SharedComponents::default();
        entity.insert(work);
        let entity = Arc::new(entity);
        time(&mut samples, || block_on(sec.dispatch(&event, &entity)))?;
        assert_eq!(
            block_on(entity.read::<Work>())?
                .completed
                .load(Ordering::Relaxed),
            expected
        );
    }
    samples.sort_unstable();
    println!(
        "{event:?},{rounds},{workers},{},{}",
        samples[499], samples[989]
    );
    Ok(())
}

fn time(samples: &mut [u128], mut dispatch: impl FnMut() -> Result<()>) -> Result<()> {
    for _ in 0..100 {
        dispatch()?;
    }
    for sample in samples {
        let started = Instant::now();
        dispatch()?;
        *sample = started.elapsed().as_nanos();
    }
    Ok(())
}

fn main() -> Result<()> {
    println!("handlers,rounds,workers,p50_ns,p99_ns");
    let mut order = [0, 1, 2, 4];
    for _ in 0..8 {
        for (event, rounds) in [(Event::One, 0), (Event::Four, 0), (Event::Four, 32768)] {
            for workers in order {
                measure(workers, event, rounds)?;
            }
        }
        order.rotate_left(1);
    }
    Ok(())
}
