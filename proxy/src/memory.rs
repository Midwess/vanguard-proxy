//! Returns freed heap memory to the operating system once the gateway goes idle.
//!
//! The global allocator is jemalloc with Hero's `lean` profile (`#[hero::main]` in
//! `server.rs`): its background thread returns pages freed by Rust code after a second,
//! under load and at rest. glibc's heap now holds only what C code allocates with
//! `malloc`. This task still trims that heap every 250 ms while no client connection is
//! open. It was measured against glibc as the global allocator, before jemalloc
//! (`research/measurements/2026-12-15-memory.md`); with jemalloc it is expected to matter
//! little, and it stays until a new measurement decides. Under load it never runs:
//! trimming every 250 ms during a burst cut throughput by half or more.

use std::sync::atomic::{AtomicUsize, Ordering};
use tokio_util::sync::CancellationToken;

/// Client connections open on every listener and worker. An independent counter: nothing
/// is published through it, so `Relaxed` suffices.
static OPEN_CONNECTIONS: AtomicUsize = AtomicUsize::new(0);

/// Counts one client connection for as long as it lives.
pub struct OpenConnection(());

impl OpenConnection {
    pub fn open() -> Self {
        OPEN_CONNECTIONS.fetch_add(1, Ordering::Relaxed);
        Self(())
    }
}

impl Drop for OpenConnection {
    fn drop(&mut self) {
        OPEN_CONNECTIONS.fetch_sub(1, Ordering::Relaxed);
    }
}

fn idle() -> bool {
    OPEN_CONNECTIONS.load(Ordering::Relaxed) == 0
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
const INTERVAL: std::time::Duration = std::time::Duration::from_millis(250);

/// Releases free heap pages while the gateway is idle, until `stop`.
pub async fn release_free_heap(stop: CancellationToken) {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        let mut tick = tokio::time::interval(INTERVAL);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = stop.cancelled() => return,
                _ = tick.tick() => {
                    if idle() {
                        trim();
                    }
                }
            }
        }
    }
    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    {
        let _ = idle;
        stop.cancelled().await;
    }
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn trim() {
    // SAFETY: `malloc_trim` takes no pointers and is safe to call from any thread at any
    // time; glibc locks each arena while it releases that arena's free pages. A zero pad
    // keeps no extra memory at the top of the heap.
    unsafe {
        libc::malloc_trim(0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn the_gateway_allocates_through_jemalloc() {
        let block = std::hint::black_box(vec![1u8; 8 << 20]);
        let stats = hero::allocator::stats().expect("jemalloc reports its counters");
        // Without jemalloc as the global allocator, it would hold only its own metadata.
        assert!(stats.allocated >= block.len(), "{stats:?}");
        assert!(stats.resident >= stats.active && stats.active >= stats.allocated);
    }

    #[tokio::test]
    async fn stops_when_the_gateway_stops() {
        let stop = CancellationToken::new();
        stop.cancel();
        tokio::time::timeout(Duration::from_secs(1), release_free_heap(stop))
            .await
            .expect("returns once stopped");
    }
}
