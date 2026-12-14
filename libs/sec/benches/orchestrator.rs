use futures_lite::future::{block_on, yield_now};
use sec::{Components, Mut, Orchestrator, World, orchestrator};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::atomic::{AtomicUsize, Ordering},
    time::Instant,
};

struct CountingAllocator;
static ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        // SAFETY: The allocation request is forwarded unchanged to the system allocator.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: This pointer and layout came from the same system allocator.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[derive(PartialEq)]
enum Event {
    Ready,
    FollowUp,
    Unmatched0,
    Unmatched1,
    Unmatched2,
    Unmatched3,
    Unmatched4,
    Unmatched5,
    Unmatched6,
    Unmatched7,
    Unmatched8,
    Unmatched9,
    Unmatched10,
    Unmatched11,
    Unmatched12,
    Unmatched13,
    Unmatched14,
}

struct Body(usize);
struct Route(usize);

async fn read_body(body: Mut<'_, Body>) -> sec::Result<()> {
    yield_now().await;
    finish_read(body).await
}

async fn finish_read(mut body: Mut<'_, Body>) -> sec::Result<()> {
    body.0 += 1;
    Ok(())
}

async fn select_route(mut route: Mut<'_, Route>) -> sec::Result<()> {
    route.0 += 1;
    Ok(())
}

async fn return_event(body: Mut<'_, Body>) -> sec::Result<Option<Event>> {
    read_body(body).await?;
    Ok(Some(Event::FollowUp))
}

#[sec::stream_events]
async fn emit_during_io(body: Mut<'_, Body>) -> sec::Result<()> {
    yield_event!(Event::FollowUp);
    finish_read(body).await
}

const BURST: usize = 8;

#[sec::stream_events]
async fn emit_burst(mut body: Mut<'_, Body>) -> sec::Result<()> {
    for _ in 0..BURST {
        yield_event!(Event::FollowUp);
    }
    body.0 += 1;
    Ok(())
}

fn main() -> sec::Result<()> {
    let ordered = Orchestrator::new(orchestrator! {
        on Event::Ready {
            async read_body;
            async select_route;
        }
    })?;
    let parallel = Orchestrator::new(orchestrator! {
        on Event::Ready {
            parallel {
                async read_body;
                async select_route;
            }
        }
    })?;
    let completion = Orchestrator::new(orchestrator! {
        on Event::Ready { async return_event; }
        on Event::FollowUp { async select_route; }
    })?;
    let mid_handler = Orchestrator::new(orchestrator! {
        on Event::Ready { async emit_during_io; }
        on Event::FollowUp { async select_route; }
    })?;
    let burst = Orchestrator::new(orchestrator! {
        on Event::Ready { async emit_burst; }
        on Event::FollowUp { async select_route; }
    })?;
    let wide_sequence = Orchestrator::new(orchestrator! {
        on Event::Ready { async return_event; }
        on Event::FollowUp {
            async select_route;
            async select_route;
            async select_route;
            async select_route;
            async select_route;
            async select_route;
            async select_route;
            async select_route;
            async select_route;
            async select_route;
        }
    })?;
    let many_blocks = Orchestrator::new(orchestrator! {
        on Event::Unmatched0 { async select_route; }
        on Event::Unmatched1 { async select_route; }
        on Event::Unmatched2 { async select_route; }
        on Event::Unmatched3 { async select_route; }
        on Event::Unmatched4 { async select_route; }
        on Event::Unmatched5 { async select_route; }
        on Event::Unmatched6 { async select_route; }
        on Event::Unmatched7 { async select_route; }
        on Event::Unmatched8 { async select_route; }
        on Event::Unmatched9 { async select_route; }
        on Event::Unmatched10 { async select_route; }
        on Event::Unmatched11 { async select_route; }
        on Event::Unmatched12 { async select_route; }
        on Event::Unmatched13 { async select_route; }
        on Event::Unmatched14 { async select_route; }
        on Event::Ready {
            async read_body;
            async select_route;
        }
    })?;
    let world = World::default();
    let separate = make_components(false);
    let packed = make_components(true);
    println!("state construction: {separate} separate vs {packed} packed allocations");
    for (name, schedule, routes) in [
        ("ordered", ordered, 1),
        ("parallel", parallel, 1),
        ("completion", completion, 1),
        ("mid-handler", mid_handler, 1),
        ("burst of eight", burst, BURST),
        ("ten follow-up steps", wide_sequence, 10),
        ("sixteen event blocks", many_blocks, 1),
    ] {
        let mut components = Components::default();
        components.insert_bundle((Body(0), Route(0)));
        let future_bytes =
            std::mem::size_of_val(&schedule.dispatch(&Event::Ready, &mut components, &world));
        let mut samples = [(0.0_f64, 0_usize); 5];
        for (time, allocations) in &mut samples {
            let old_body = components.read::<Body>()?.0;
            let old_routes = components.read::<Route>()?.0;
            (*time, *allocations) = block_on(async {
                const EVENTS: usize = 100_000;
                schedule
                    .dispatch(&Event::Ready, &mut components, &world)
                    .await?;
                let start = Instant::now();
                let before = ALLOCATIONS.load(Ordering::Relaxed);
                for _ in 0..EVENTS {
                    schedule
                        .dispatch(&Event::Ready, &mut components, &world)
                        .await?;
                }
                let allocations = ALLOCATIONS.load(Ordering::Relaxed) - before;
                let time = start.elapsed().as_secs_f64() * 1e9 / EVENTS as f64;
                assert_eq!(components.read::<Body>()?.0 - old_body, EVENTS + 1);
                assert_eq!(
                    components.read::<Route>()?.0 - old_routes,
                    (EVENTS + 1) * routes
                );
                Ok::<_, sec::Error>((time, allocations))
            })?;
        }
        samples.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        let (time, allocations) = samples[2];
        println!(
            "{name}: {time:.0} ns/event, {:.4} allocations/event, {future_bytes} B dispatch future",
            allocations as f64 / 100_000.0
        );
    }
    Ok(())
}

fn make_components(packed: bool) -> usize {
    let before = ALLOCATIONS.load(Ordering::Relaxed);
    let mut components = Components::default();
    if packed {
        components.insert_bundle((Body(0), Route(0)));
    } else {
        components.insert(Body(0));
        components.insert(Route(0));
    }
    std::hint::black_box(&components);
    ALLOCATIONS.load(Ordering::Relaxed) - before
}
