mod middleware;
mod refresh;
mod replicas;
mod snapshot;
#[cfg(test)]
mod tests;

use crate::upstream::{dns::AddressBook, health::Health};
use sec::{Res, World};
use std::{cell::RefCell, rc::Rc, sync::Arc, thread};
use tokio_util::sync::CancellationToken;

pub use middleware::{MiddlewareChain, MiddlewareIndex, NamedMiddleware};
pub use refresh::Reload;
#[allow(unused_imports, reason = "used as forwarding lands")]
pub use replicas::{Destination, Dial, Listener, Replica, ReplicaIndex, Scheme, Tier};
pub use snapshot::{Matched, SelectedRoute, Snapshot};

#[derive(Clone)]
pub struct Router(Rc<World>);

impl Router {
    /// Builds the worker's SEC world: the routing snapshot plus per-worker plugin state,
    /// which lives beside the snapshot so configuration reloads do not reset it.
    pub fn new(snapshot: Arc<Snapshot>) -> Self {
        let mut world = World::default();
        world.insert_resource(RefCell::new(snapshot));
        world.insert_resource(RefCell::new(Arc::new(AddressBook::default())));
        crate::plugins::install_worker_state(&mut world);
        crate::upstream::install_worker_state(&mut world);
        Self(Rc::new(world))
    }

    pub fn snapshot(&self) -> Res<'_, RefCell<Arc<Snapshot>>> {
        self.0
            .resource()
            .expect("router always registers its snapshot")
    }

    pub fn world(&self) -> &World {
        &self.0
    }

    /// The latest resolved replica addresses.
    pub fn addresses(&self) -> Res<'_, RefCell<Arc<AddressBook>>> {
        self.0
            .resource()
            .expect("router always registers an address book")
    }

    /// Uses `upstream_tls` (the configured CA bundle) for new TLS connections to replicas.
    pub fn replace_upstream_tls(&self, upstream_tls: Arc<crate::upstream::tls::UpstreamTls>) {
        self.0
            .resource::<RefCell<Arc<crate::upstream::tls::UpstreamTls>>>()
            .expect("router always registers upstream TLS")
            .replace(upstream_tls);
    }

    pub fn replace_addresses(&self, addresses: Arc<AddressBook>) {
        self.addresses().replace(addresses);
    }

    /// Adopts new snapshots and address books until stopped.
    pub async fn follow(&self, updates: crate::worker::Updates, stop: CancellationToken) {
        let crate::worker::Updates {
            mut snapshots,
            mut addresses,
            mut readiness,
        } = updates;
        let active = self.snapshot();
        let mut follow_addresses = true;
        let mut follow_readiness = true;
        let health = self
            .world()
            .resource::<RefCell<Health>>()
            .expect("router registers upstream health");
        health
            .borrow_mut()
            .update_readiness(readiness.borrow_and_update().clone());
        loop {
            tokio::select! {
                biased;
                _ = stop.cancelled() => return,
                update = snapshots.changed() => {
                    if update.is_err() { return; }
                    let snapshot = Arc::clone(&snapshots.borrow_and_update());
                    log::debug!(event = "routing.worker_updated", worker = thread::current().name().unwrap_or("proxy"), revision = snapshot.revision; "worker adopted routing configuration");
                    active.replace(snapshot);
                }
                update = addresses.changed(), if follow_addresses => {
                    if update.is_err() {
                        follow_addresses = false;
                        continue;
                    }
                    let book = Arc::clone(&addresses.borrow_and_update());
                    self.replace_addresses(book);
                }
                update = readiness.changed(), if follow_readiness => {
                    if update.is_err() {
                        follow_readiness = false;
                        continue;
                    }
                    health.borrow_mut().update_readiness(readiness.borrow_and_update().clone());
                }
            }
        }
    }
}
