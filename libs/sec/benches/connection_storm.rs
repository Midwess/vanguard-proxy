//! Drives many concurrent connections through local workers, each dispatching many
//! events, to expose throughput, latency tails, memory per connection, and limits.
//!
//! Environment: SEC_STORM_CONNECTIONS (default 10000), SEC_STORM_EVENTS (default 1000),
//! SEC_STORM_WORKERS (default: available parallelism), SEC_STORM_IN_FLIGHT (jobs per
//! worker; default: enough for every connection at once). Arguments select scenarios.

use futures_lite::future::{block_on, yield_now};
use futures_util::{StreamExt, stream::FuturesUnordered};
use sec::{Components, Mut, Orchestrator, Read, Res, World, orchestrator};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    fs::File,
    hint::black_box,
    io,
    os::unix::fs::FileExt,
    rc::Rc,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed},
    },
    thread,
    time::{Duration, Instant},
};

// Allocation counters are sharded per thread so counting does not serialize workers.
#[repr(align(128))]
struct Shard(AtomicU64);

static SHARDS: [Shard; 64] = [const { Shard(AtomicU64::new(0)) }; 64];
static NEXT_SHARD: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static SHARD_INDEX: Cell<usize> = const { Cell::new(usize::MAX) };
}

struct CountingAllocator;

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

// SAFETY: Each operation forwards the pointer and layout to the system allocator unchanged.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let index = SHARD_INDEX
            .try_with(|index| {
                if index.get() == usize::MAX {
                    index.set(NEXT_SHARD.fetch_add(1, Relaxed) % SHARDS.len());
                }
                index.get()
            })
            .unwrap_or(0);
        SHARDS[index].0.fetch_add(1, Relaxed);
        // SAFETY: The allocation request is forwarded unchanged.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: The pointer and layout were supplied by the caller for System.
        unsafe { System.dealloc(ptr, layout) }
    }
}

fn allocations() -> u64 {
    SHARDS.iter().map(|shard| shard.0.load(Relaxed)).sum()
}

// Dispatch latencies collect in worker-local histograms that merge when workers exit.
const BUCKETS: usize = 256;

struct LocalHistogram([Cell<u64>; BUCKETS]);

impl Drop for LocalHistogram {
    fn drop(&mut self) {
        let mut total = DISPATCH_LATENCY.lock().unwrap();
        for (total, local) in total.iter_mut().zip(&self.0) {
            *total += local.get();
        }
    }
}

thread_local! {
    static LOCAL_LATENCY: LocalHistogram =
        const { LocalHistogram([const { Cell::new(0) }; BUCKETS]) };
}

static DISPATCH_LATENCY: Mutex<[u64; BUCKETS]> = Mutex::new([0; BUCKETS]);
static ALIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK_ALIVE: AtomicUsize = AtomicUsize::new(0);

/// Four buckets per power of two, so quantiles are within about 19%.
fn bucket(nanos: u64) -> usize {
    let nanos = nanos.max(1);
    let octave = 63 - nanos.leading_zeros() as usize;
    let fraction = if octave >= 2 {
        ((nanos >> (octave - 2)) & 3) as usize
    } else {
        0
    };
    (octave * 4 + fraction).min(BUCKETS - 1)
}

fn bucket_upper(index: usize) -> u64 {
    let (octave, fraction) = (index / 4, index % 4);
    if octave >= 2 {
        (5 + fraction as u64) << (octave - 2)
    } else {
        1 << (octave + 1)
    }
}

fn histogram_quantile(histogram: &[u64; BUCKETS], quantile: f64) -> u64 {
    let total: u64 = histogram.iter().sum();
    let target = ((total as f64) * quantile).ceil().max(1.0) as u64;
    let mut seen = 0;
    for (index, count) in histogram.iter().enumerate() {
        seen += count;
        if seen >= target {
            return bucket_upper(index);
        }
    }
    0
}

#[derive(PartialEq)]
enum Event {
    Header,
    Chunk,
    Parsed,
}

struct Decoder(u64);
struct Store(u64);
struct Translator(u64);
struct Usage(u64);
struct Limits(u64);

/// Pending once, like an I/O wait that has completed by the next poll.
async fn io_wait() {
    yield_now().await;
}

async fn authorize(limits: Res<'_, Limits>, mut usage: Mut<'_, Usage>) -> sec::Result<()> {
    usage.0 = usage.0.max(black_box(limits.0));
    Ok(())
}

async fn check_limits(limits: Res<'_, Limits>) -> sec::Result<()> {
    black_box(limits.0);
    Ok(())
}

async fn inspect(decoder: Read<'_, Decoder>) -> sec::Result<()> {
    black_box(decoder.0);
    Ok(())
}

async fn account(mut usage: Mut<'_, Usage>) -> sec::Result<()> {
    usage.0 += 1;
    Ok(())
}

async fn append(mut store: Mut<'_, Store>) -> sec::Result<()> {
    io_wait().await;
    store.0 += 1;
    Ok(())
}

async fn translate(mut translator: Mut<'_, Translator>) -> sec::Result<()> {
    io_wait().await;
    translator.0 += 1;
    Ok(())
}

async fn parse(mut decoder: Mut<'_, Decoder>) -> sec::Result<Option<Event>> {
    io_wait().await;
    decoder.0 += 1;
    Ok(Some(Event::Parsed))
}

async fn forward(mut translator: Mut<'_, Translator>) -> sec::Result<()> {
    io_wait().await;
    translator.0 += 1;
    Ok(())
}

#[sec::stream_events]
async fn decode_stream(mut decoder: Mut<'_, Decoder>) -> sec::Result<()> {
    for _ in 0..4 {
        io_wait().await;
        decoder.0 += 1;
        yield_event!(Event::Parsed);
    }
    Ok(())
}

async fn observe(limits: Res<'_, Limits>) -> sec::Result<()> {
    io_wait().await;
    black_box(limits.0);
    Ok(())
}

#[derive(Clone, Copy, PartialEq)]
enum Scenario {
    Ordered,
    ChunkStage,
    FollowUp,
    Streaming,
    Wide64,
}

impl Scenario {
    const ALL: [Self; 5] = [
        Self::Ordered,
        Self::ChunkStage,
        Self::FollowUp,
        Self::Streaming,
        Self::Wide64,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::Ordered => "ordered",
            Self::ChunkStage => "chunk-stage",
            Self::FollowUp => "follow-up",
            Self::Streaming => "streaming",
            Self::Wide64 => "wide-64",
        }
    }

    /// Handler runs per chunk event, for the handler throughput figure.
    fn handlers_per_chunk(self) -> u64 {
        match self {
            Self::Ordered => 2,
            Self::ChunkStage => 3,
            Self::FollowUp => 2,
            Self::Streaming => 5,
            Self::Wide64 => 64,
        }
    }

    fn orchestrator(self) -> sec::Result<Orchestrator> {
        match self {
            Self::Ordered => Orchestrator::new(orchestrator! {
                on Event::Header { async authorize; }
                on Event::Chunk {
                    async inspect;
                    async account;
                }
            }),
            Self::ChunkStage => Orchestrator::new(orchestrator! {
                on Event::Header {
                    async authorize;
                    parallel { async check_limits; async inspect; }
                }
                on Event::Chunk {
                    parallel { async append; async translate; }
                    async account;
                }
            }),
            Self::FollowUp => Orchestrator::new(orchestrator! {
                on Event::Header { async authorize; }
                on Event::Chunk { async parse; }
                on Event::Parsed { async forward; }
            }),
            Self::Streaming => Orchestrator::new(orchestrator! {
                on Event::Header { async authorize; }
                on Event::Chunk { async decode_stream; }
                on Event::Parsed { async forward; }
            }),
            Self::Wide64 => Orchestrator::new(orchestrator! {
                on Event::Header { async authorize; }
                on Event::Chunk {
                    parallel {
                        async observe; async observe; async observe; async observe;
                        async observe; async observe; async observe; async observe;
                        async observe; async observe; async observe; async observe;
                        async observe; async observe; async observe; async observe;
                        async observe; async observe; async observe; async observe;
                        async observe; async observe; async observe; async observe;
                        async observe; async observe; async observe; async observe;
                        async observe; async observe; async observe; async observe;
                        async observe; async observe; async observe; async observe;
                        async observe; async observe; async observe; async observe;
                        async observe; async observe; async observe; async observe;
                        async observe; async observe; async observe; async observe;
                        async observe; async observe; async observe; async observe;
                        async observe; async observe; async observe; async observe;
                        async observe; async observe; async observe; async observe;
                        async observe; async observe; async observe; async observe;
                    }
                }
            }),
        }
    }
}

struct Connection {
    errors: u32,
    finished: Instant,
}

struct Config {
    connections: usize,
    events: usize,
    workers: usize,
    in_flight: usize,
}

fn env_or(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

/// Samples resident memory without allocating, so sampling does not disturb the counts.
struct ResidentSampler {
    stop: AtomicBool,
    peak_kib: AtomicU64,
}

fn resident_kib(status: &File, buffer: &mut [u8; 4096]) -> u64 {
    let Ok(read) = status.read_at(buffer, 0) else {
        return 0;
    };
    let text = &buffer[..read];
    let Some(start) = text.windows(6).position(|window| window == b"VmRSS:") else {
        return 0;
    };
    text[start + 6..]
        .iter()
        .skip_while(|byte| !byte.is_ascii_digit())
        .take_while(|byte| byte.is_ascii_digit())
        .fold(0, |value, digit| value * 10 + u64::from(digit - b'0'))
}

fn run_scenario(scenario: Scenario, config: &Config) -> sec::Result<()> {
    use sec::tasks::local_pool::LocalPoolBuilder;

    let in_flight = config.in_flight;
    let events = config.events;
    let pool = LocalPoolBuilder::new()
        .num_threads(config.workers)
        .queue_capacity(1024)
        .max_in_flight_per_worker(in_flight)
        .build_typed_with(move || {
            let shared = Rc::new((scenario.orchestrator()?, {
                let mut world = World::default();
                world.insert_resource(Limits(7));
                world
            }));
            Ok(async move |_: usize| {
                let alive = ALIVE.fetch_add(1, Relaxed) + 1;
                PEAK_ALIVE.fetch_max(alive, Relaxed);
                let (schedule, world) = &*shared;
                let mut components = Components::default();
                components.insert_bundle((Decoder(0), Store(0), Translator(0), Usage(0)));
                let mut errors = 0;
                for index in 0..events {
                    // The connection waits for its next frame before each event.
                    io_wait().await;
                    let event = if index == 0 {
                        Event::Header
                    } else {
                        Event::Chunk
                    };
                    let started = Instant::now();
                    if schedule
                        .dispatch(&event, &mut components, world)
                        .await
                        .is_err()
                    {
                        errors += 1;
                    }
                    let elapsed = started.elapsed().as_nanos() as u64;
                    LOCAL_LATENCY.with(|histogram| {
                        let cell = &histogram.0[bucket(elapsed)];
                        cell.set(cell.get() + 1);
                    });
                }
                drop(components);
                ALIVE.fetch_sub(1, Relaxed);
                Connection {
                    errors,
                    finished: Instant::now(),
                }
            })
        })?;
    let handle = pool.handle();

    let status = File::open("/proc/self/status")?;
    let mut buffer = [0; 4096];
    let base_kib = resident_kib(&status, &mut buffer);
    let sampler = ResidentSampler {
        stop: AtomicBool::new(false),
        peak_kib: AtomicU64::new(base_kib),
    };
    PEAK_ALIVE.store(0, Relaxed);
    let allocations_before = allocations();

    let (wall, connection_latency, errors) = thread::scope(|scope| {
        scope.spawn(|| {
            let mut buffer = [0; 4096];
            while !sampler.stop.load(Relaxed) {
                sampler
                    .peak_kib
                    .fetch_max(resident_kib(&status, &mut buffer), Relaxed);
                thread::sleep(Duration::from_millis(2));
            }
        });
        let result = block_on(async {
            let mut submitted = Vec::with_capacity(config.connections);
            let mut pending = FuturesUnordered::new();
            let started = Instant::now();
            for id in 0..config.connections {
                submitted.push(Instant::now());
                let reply = handle.dispatch(id).await?;
                pending.push(async move { (id, reply.await) });
            }
            let mut latency = Vec::with_capacity(config.connections);
            let mut errors = 0_u64;
            while let Some((id, reply)) = pending.next().await {
                let connection = reply.map_err(|_| io::Error::other("connection cancelled"))?;
                errors += u64::from(connection.errors);
                latency.push(connection.finished.duration_since(submitted[id]));
            }
            Ok::<_, sec::Error>((started.elapsed(), latency, errors))
        });
        sampler.stop.store(true, Relaxed);
        result
    })?;
    let allocations_during = allocations() - allocations_before;
    // Joining the workers merges their latency histograms.
    drop(handle);
    drop(pool);

    let histogram = std::mem::replace(&mut *DISPATCH_LATENCY.lock().unwrap(), [0; BUCKETS]);
    let mut connection_latency = connection_latency;
    connection_latency.sort_unstable();
    let percentile = |values: &[Duration], quantile: f64| {
        values[((values.len() as f64 * quantile).ceil() as usize).clamp(1, values.len()) - 1]
    };
    let total_events = (config.connections * config.events) as f64;
    let handler_runs = config.connections as u64
        * (1 + (config.events as u64 - 1) * scenario.handlers_per_chunk());
    let peak_alive = PEAK_ALIVE.load(Relaxed);
    let grown_kib = sampler.peak_kib.load(Relaxed).saturating_sub(base_kib);
    println!(
        "{}, {:.3}, {:.2}, {:.1}, {}, {}, {}, {}, {:.0}, {:.0}, {}, {}, {:.1}, {:.4}, {}",
        scenario.name(),
        wall.as_secs_f64(),
        total_events / wall.as_secs_f64() / 1e6,
        handler_runs as f64 / wall.as_secs_f64() / 1e6,
        histogram_quantile(&histogram, 0.5),
        histogram_quantile(&histogram, 0.99),
        histogram_quantile(&histogram, 0.999),
        histogram_quantile(&histogram, 1.0),
        percentile(&connection_latency, 0.5).as_secs_f64() * 1e3,
        percentile(&connection_latency, 0.99).as_secs_f64() * 1e3,
        peak_alive,
        grown_kib / 1024,
        grown_kib as f64 * 1024.0 / peak_alive.max(1) as f64,
        allocations_during as f64 / total_events,
        errors,
    );
    Ok(())
}

/// Finds how many follow-up events one handler can queue before dispatch fails.
fn burst_limit() -> sec::Result<()> {
    #[derive(PartialEq)]
    struct Burst;
    struct Count(usize);

    #[sec::stream_events]
    async fn fan_out(count: Res<'_, Count>) -> sec::Result<()> {
        for _ in 0..count.0 {
            yield_event!(Event::Parsed);
        }
        Ok(())
    }

    print!("burst limit (follow-ups from one handler -> result):");
    for count in [16, 32, 63, 64, 65, 128, 1000] {
        let schedule = Orchestrator::new(orchestrator! {
            on Burst { async fan_out; }
            on Event::Parsed { async forward; }
        })?;
        let mut world = World::default();
        world.insert_resource(Count(count));
        let mut components = Components::default();
        components.insert(Translator(0));
        let result = block_on(schedule.dispatch(&Burst, &mut components, &world));
        let forwarded = components.read::<Translator>()?.0;
        match result {
            Ok(()) => print!(" {count}: ok ({forwarded} forwarded);"),
            Err(error) => print!(" {count}: {error} ({forwarded} forwarded);"),
        }
    }
    println!();
    Ok(())
}

fn main() -> sec::Result<()> {
    let connections = env_or("SEC_STORM_CONNECTIONS", 10_000);
    let workers = env_or(
        "SEC_STORM_WORKERS",
        thread::available_parallelism().map_or(1, usize::from),
    );
    let config = Config {
        connections,
        events: env_or("SEC_STORM_EVENTS", 1_000),
        workers,
        in_flight: env_or("SEC_STORM_IN_FLIGHT", connections.div_ceil(workers) * 2),
    };
    let selected: Vec<String> = std::env::args()
        .skip(1)
        .filter(|a| !a.starts_with('-'))
        .collect();
    println!(
        "{} connections x {} events on {} local workers, {} in flight per worker",
        config.connections, config.events, config.workers, config.in_flight
    );
    println!(
        "scenario, wall (s), events (M/s), handler runs (M/s), dispatch p50 (ns), p99 (ns), \
         p99.9 (ns), max (ns), connection p50 (ms), p99 (ms), peak live connections, \
         peak RSS growth (MiB), bytes per live connection, allocations per event, errors"
    );
    for scenario in Scenario::ALL {
        if selected.is_empty() || selected.iter().any(|name| name == scenario.name()) {
            run_scenario(scenario, &config)?;
        }
    }
    if selected.is_empty() || selected.iter().any(|name| name == "burst-limit") {
        burst_limit()?;
    }
    Ok(())
}
