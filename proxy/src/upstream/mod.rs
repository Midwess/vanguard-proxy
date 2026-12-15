//! Upstream selection and forwarding. Forwarding arrives with the upstream sub-project.

pub(crate) mod balance;
pub(crate) mod dns;
pub(crate) mod headers;

use std::cell::RefCell;

/// Registers per-worker upstream state in the worker's SEC world. It lives beside the
/// routing snapshot, so configuration reloads keep rotations (and later, health).
pub fn install_worker_state(world: &mut sec::World) {
    world.insert_resource(RefCell::new(balance::Balancer::default()));
}
