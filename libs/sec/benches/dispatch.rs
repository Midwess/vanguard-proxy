use futures_lite::future::{block_on, yield_now};
use sec::{Components, Mut, Orchestrator, Read, Result, World, orchestrator};
use std::{hint::black_box, io, time::Instant};

#[derive(PartialEq)]
enum Event {
    Call,
    Parallel,
    Finish,
    Completed,
}

struct Argument(u64);
struct Reply(u64);
struct Audit(u64);

async fn reply(argument: Read<'_, Argument>, mut reply: Mut<'_, Reply>) -> Result<()> {
    reply.0 = reply.0.wrapping_add(argument.0);
    Ok(())
}

async fn wait_and_reply(argument: Read<'_, Argument>, mut reply: Mut<'_, Reply>) -> Result<()> {
    yield_now().await;
    reply.0 = reply.0.wrapping_add(argument.0);
    Ok(())
}

async fn audit(argument: Read<'_, Argument>, mut audit: Mut<'_, Audit>) -> Result<()> {
    yield_now().await;
    audit.0 = audit.0.wrapping_add(argument.0);
    Ok(())
}

async fn complete(argument: Read<'_, Argument>, reply: Mut<'_, Reply>) -> Result<Option<Event>> {
    wait_and_reply(argument, reply).await?;
    Ok(Some(Event::Completed))
}

struct Case {
    name: &'static str,
    event: Event,
    iterations: usize,
    replies: u64,
    audits: u64,
}

const CASES: &[Case] = &[
    Case {
        name: "single",
        event: Event::Call,
        iterations: 150_000,
        replies: 1,
        audits: 0,
    },
    Case {
        name: "parallel",
        event: Event::Parallel,
        iterations: 25_000,
        replies: 2,
        audits: 1,
    },
    Case {
        name: "follow-up",
        event: Event::Finish,
        iterations: 25_000,
        replies: 1,
        audits: 1,
    },
];

fn measure(schedule: &Orchestrator, case: &Case, samples: usize) -> Result<()> {
    let mut components = Components::default();
    components.insert_bundle((Argument(black_box(3)), Reply(0), Audit(0)));
    let world = World::default();
    let warmups = case.iterations / 10;
    let mut durations = Vec::with_capacity(samples);
    block_on(async {
        for _ in 0..warmups {
            schedule
                .dispatch(black_box(&case.event), &mut components, &world)
                .await?;
        }
        for _ in 0..samples {
            let start = Instant::now();
            for _ in 0..case.iterations {
                schedule
                    .dispatch(black_box(&case.event), &mut components, &world)
                    .await?;
            }
            durations.push(start.elapsed().as_nanos() as f64 / case.iterations as f64);
        }
        Ok::<_, sec::Error>(())
    })?;

    let dispatches = (warmups + samples * case.iterations) as u64;
    assert_eq!(
        black_box(components.read::<Reply>()?.0),
        3 * dispatches * case.replies
    );
    assert_eq!(
        black_box(components.read::<Audit>()?.0),
        3 * dispatches * case.audits
    );
    print!("{}", case.name);
    for ns in durations {
        print!(" {ns:.3}");
    }
    println!();
    Ok(())
}

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1).filter(|arg| arg != "--bench");
    let selected = args.next();
    let samples = args
        .next()
        .map_or(Ok(24), |value| value.parse::<usize>())
        .map_err(io::Error::other)?;
    if samples == 0
        || args.next().is_some()
        || selected
            .as_ref()
            .is_some_and(|name| !CASES.iter().any(|case| case.name == name))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: dispatch [single|parallel|follow-up] [samples]",
        )
        .into());
    }
    let schedule = Orchestrator::new(orchestrator! {
        on Event::Call { async reply; }
        on Event::Parallel { parallel { async wait_and_reply; async audit; async reply; } }
        on Event::Finish { async complete; }
        on Event::Completed { async audit; }
    })?;
    for case in CASES
        .iter()
        .filter(|case| selected.as_ref().is_none_or(|name| case.name == name))
    {
        measure(&schedule, case, samples)?;
    }
    Ok(())
}
