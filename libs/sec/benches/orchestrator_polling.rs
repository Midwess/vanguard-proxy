use sec::{
    AsyncComponent, Components, Mut, Orchestrator, Parallel, Res, World, orchestrator,
    orchestrator::{EventHandlers, HandlerPolling},
};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::{Cell, RefCell},
    future::{Future, poll_fn},
    hint::black_box,
    io,
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    time::Instant,
};

struct CountingAllocator;
static ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

// SAFETY: Each operation forwards the pointer and layout to the system allocator unchanged.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        // SAFETY: The allocation request is forwarded unchanged.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: The pointer and layout were supplied by the caller for System.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[derive(PartialEq)]
struct Start;

#[derive(PartialEq)]
struct Begin;

#[sec::stream_events]
async fn kickoff() -> sec::Result<()> {
    yield_event!(Start);
    Ok(())
}

#[derive(Default)]
struct Gate {
    signaled: Cell<bool>,
    waker: RefCell<Option<Waker>>,
}

impl Gate {
    fn wake(&self) {
        self.signaled.set(true);
        if let Some(waker) = self.waker.borrow_mut().take() {
            waker.wake();
        }
    }
}

struct Workload {
    gates: Vec<Gate>,
    signals: usize,
    admitted: Cell<usize>,
    finished: Cell<usize>,
}

async fn handler(work: Res<'_, Workload>) -> sec::Result<()> {
    let index = work.admitted.get();
    work.admitted.set(index + 1);
    let gate = &work.gates[index];
    let mut remaining = work.signals;
    poll_fn(|cx| {
        if gate.signaled.replace(false) {
            remaining -= 1;
        }
        if remaining == 0 {
            work.finished.set(work.finished.get() + 1);
            Poll::Ready(())
        } else {
            let mut saved = gate.waker.borrow_mut();
            if !saved.as_ref().is_some_and(|old| old.will_wake(cx.waker())) {
                *saved = Some(cx.waker().clone());
            }
            Poll::Pending
        }
    })
    .await;
    Ok(())
}

macro_rules! handlers {
    () => { () };
    ($head:literal $(,$tail:literal)*) => {
        (AsyncComponent::new(handler), handlers!($($tail),*))
    };
}

macro_rules! schedule {
    ($($indices:literal),+) => {
        (
            Orchestrator::new((EventHandlers::new(Start, (Parallel::new(handlers!($($indices),+)), ())), ()))?,
            Orchestrator::new((
                EventHandlers::new(Begin, (AsyncComponent::new(kickoff), ())),
                (EventHandlers::new(Start, (Parallel::new(handlers!($($indices),+)), ())), ()),
            ))?,
        )
    };
}

const ITERATIONS: usize = 8_000;
const SAMPLES: usize = 5;
const POLLERS: [HandlerPolling; 4] = [
    HandlerPolling::Scan,
    HandlerPolling::Growable,
    HandlerPolling::Bounded,
    HandlerPolling::Auto,
];

#[derive(Default)]
struct Ready(AtomicBool);

impl Wake for Ready {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

fn poll_until_parked<F: Future>(
    mut future: std::pin::Pin<&mut F>,
    waker: &Waker,
    ready: &Ready,
) -> Poll<F::Output> {
    let mut context = Context::from_waker(waker);
    loop {
        ready.0.store(false, Ordering::Relaxed);
        let result = future.as_mut().poll(&mut context);
        if result.is_ready() || !ready.0.load(Ordering::Relaxed) {
            return result;
        }
    }
}

fn operation(
    schedule: &Orchestrator,
    components: &mut Components,
    world: &World,
    workload: &Workload,
    polling: HandlerPolling,
    emitting: bool,
    driver: (&Waker, &Ready),
) -> sec::Result<()> {
    let (waker, ready) = driver;
    workload.admitted.set(0);
    workload.finished.set(0);
    let mut dispatch = pin!(async {
        if emitting {
            schedule
                .dispatch_with_polling(&Begin, components, world, polling)
                .await
        } else {
            schedule
                .dispatch_with_polling(&Start, components, world, polling)
                .await
        }
    });
    let mut polled = poll_until_parked(dispatch.as_mut(), waker, ready);
    for _ in 0..workload.signals {
        for gate in &workload.gates {
            assert!(polled.is_pending(), "event finished before all wakes");
            gate.wake();
            polled = poll_until_parked(dispatch.as_mut(), waker, ready);
        }
    }
    match polled {
        Poll::Ready(result) => result?,
        Poll::Pending => return Err(io::Error::other("event still pending after all wakes").into()),
    }
    assert_eq!(black_box(workload.finished.get()), workload.gates.len());
    Ok(())
}

fn measure(
    schedule: &Orchestrator,
    width: usize,
    signals: usize,
    emitting: bool,
) -> sec::Result<()> {
    let mut world = World::default();
    world.insert_resource(Workload {
        gates: (0..width).map(|_| Gate::default()).collect(),
        signals,
        admitted: Cell::new(0),
        finished: Cell::new(0),
    });
    let workload = world.resource::<Workload>()?;
    let ready = Arc::new(Ready::default());
    let waker = Waker::from(Arc::clone(&ready));
    let mut samples: [Vec<_>; POLLERS.len()] = std::array::from_fn(|_| Vec::with_capacity(SAMPLES));
    let mut components: [Components; POLLERS.len()] =
        std::array::from_fn(|_| Components::default());
    for sample in 0..SAMPLES {
        for offset in 0..POLLERS.len() {
            let index = (sample + offset) % POLLERS.len();
            let polling = POLLERS[index];
            let components = &mut components[index];
            operation(
                schedule,
                components,
                &world,
                &workload,
                polling,
                emitting,
                (&waker, &ready),
            )?;
            let before = ALLOCATIONS.load(Ordering::Relaxed);
            let start = Instant::now();
            for _ in 0..ITERATIONS {
                operation(
                    schedule,
                    components,
                    &world,
                    &workload,
                    polling,
                    emitting,
                    (&waker, &ready),
                )?;
            }
            let time = start.elapsed().as_secs_f64() * 1e9 / ITERATIONS as f64;
            let allocations =
                (ALLOCATIONS.load(Ordering::Relaxed) - before) as f64 / ITERATIONS as f64;
            samples[index].push((time, allocations));
        }
    }
    for (polling, mut samples) in POLLERS.into_iter().zip(samples) {
        samples.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        let (time, allocations) = samples[SAMPLES / 2];
        println!("{width}, {signals}, {emitting}, {polling:?}, {time:.0}, {allocations:.2}");
    }
    Ok(())
}

fn main() -> sec::Result<()> {
    check_handoff()?;
    let schedules = [
        (2, schedule!(0, 1)),
        (8, schedule!(0, 1, 2, 3, 4, 5, 6, 7)),
        (12, schedule!(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11)),
        (
            32,
            schedule!(
                0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22,
                23, 24, 25, 26, 27, 28, 29, 30, 31
            ),
        ),
        (
            64,
            schedule!(
                0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22,
                23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43,
                44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63
            ),
        ),
    ];
    println!(
        "handlers, wakes per handler, yielded follow-up, backend, ns/event, allocations/event"
    );
    for signals in [0, 1, 4] {
        for (width, (direct, emitting)) in &schedules {
            measure(direct, *width, signals, false)?;
            measure(emitting, *width, signals, true)?;
        }
    }
    Ok(())
}

fn check_handoff() -> sec::Result<()> {
    struct Body(usize);
    #[derive(PartialEq)]
    struct Returned;

    #[sec::stream_events]
    async fn send(
        mut body: Mut<'_, Body>,
        observed: Res<'_, Cell<bool>>,
    ) -> sec::Result<Option<Returned>> {
        body.0 = 1;
        yield_event!(Start);
        assert!(observed.get());
        assert_eq!(body.0, 1);
        body.0 = 2;
        Ok(Some(Returned))
    }

    async fn observe(value: Res<'_, Cell<bool>>) -> sec::Result<()> {
        value.set(true);
        Ok(())
    }

    async fn write(mut body: Mut<'_, Body>) -> sec::Result<()> {
        assert!(body.0 >= 2);
        body.0 += 1;
        Ok(())
    }

    let schedule = Orchestrator::new(orchestrator! {
        on Begin { async send; }
        on Start {
            parallel { async write; async observe; }
        }
        on Returned { async write; }
    })?;
    for polling in POLLERS {
        let mut world = World::default();
        world.insert_resource(Cell::new(false));
        let mut components = Components::default();
        components.insert(Body(0));
        futures_lite::future::block_on(schedule.dispatch_with_polling(
            &Begin,
            &mut components,
            &world,
            polling,
        ))?;
        assert_eq!(components.read::<Body>()?.0, 4);
    }
    Ok(())
}
