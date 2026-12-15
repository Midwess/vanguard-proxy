//! Upstream selection and forwarding. Forwarding arrives with the upstream sub-project.

pub(crate) mod balance;
pub(crate) mod dns;
pub(crate) mod forward;
#[cfg(test)]
mod forward_tests;
pub(crate) mod headers;
pub(crate) mod pool;
#[cfg(test)]
pub(crate) mod testing;
pub(crate) mod timeouts;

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
}

/// Trims idle upstream connections until the worker stops.
pub async fn maintain(world: &sec::World) {
    let mut tick = interval(TRIM_INTERVAL);
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        tick.tick().await;
        if let Ok(pool) = world.resource::<RefCell<pool::Pool>>() {
            pool.borrow_mut().trim(Instant::now());
        }
    }
}
