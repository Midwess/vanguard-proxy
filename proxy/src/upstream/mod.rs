//! Upstream selection and forwarding: balancing, health, connection pooling, and TLS to
//! replicas.

pub(crate) mod balance;
pub(crate) mod dns;
pub(crate) mod forward;
#[cfg(test)]
pub(crate) mod forward_tests;
pub(crate) mod headers;
pub(crate) mod health;
pub(crate) mod pool;
pub(crate) mod preamble;
pub(crate) mod readiness;
pub(crate) mod readiness_probe;
pub(crate) mod reserved_path;
#[cfg(test)]
pub(crate) mod testing;
pub(crate) mod timeouts;
pub(crate) mod tls;
#[cfg(test)]
mod tls_tests;

use std::{
    cell::RefCell,
    time::{Duration, Instant},
};
use tokio::time::{MissedTickBehavior, interval};

/// How often idle upstream connections are checked for trimming.
const TRIM_INTERVAL: Duration = Duration::from_millis(250);

/// Registers per-worker upstream state in the worker's SEC world. It lives beside the
/// routing snapshot, so configuration reloads keep rotations, connections, and health.
pub fn install_worker_state(world: &mut sec::World) {
    world.insert_resource(RefCell::new(balance::Balancer::default()));
    world.insert_resource(RefCell::new(dns::AddressCursors::default()));
    world.insert_resource(RefCell::new(pool::Pool::default()));
    world.insert_resource(RefCell::new(health::Health::default()));
    world.insert_resource(RefCell::new(std::sync::Arc::new(
        tls::UpstreamTls::default(),
    )));
}

/// Trims idle upstream connections and probes unhealthy addresses until the worker stops.
pub async fn maintain(world: &sec::World) {
    let mut trim = interval(TRIM_INTERVAL);
    trim.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut probe = interval(health::PROBE_INTERVAL);
    probe.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = trim.tick() => {
                if let Ok(pool) = world.resource::<RefCell<pool::Pool>>() {
                    pool.borrow_mut().trim(Instant::now());
                }
            }
            _ = probe.tick() => {
                if let Ok(health) = world.resource::<RefCell<health::Health>>() {
                    health::probe(&health).await;
                }
            }
        }
    }
}
