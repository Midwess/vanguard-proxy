mod refresh;
mod snapshot;
#[cfg(test)]
mod tests;

use sec::{Res, World};
use std::{cell::RefCell, rc::Rc, sync::Arc, thread};
use tokio::sync::watch;

pub use refresh::Reload;
pub use snapshot::{SelectedRoute, Snapshot};

#[derive(Clone)]
pub struct Router(Rc<World>);

impl Router {
    pub fn new(snapshot: Arc<Snapshot>) -> Self {
        let mut world = World::default();
        world.insert_resource(RefCell::new(snapshot));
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

    pub async fn follow(
        &self,
        mut updates: watch::Receiver<Arc<Snapshot>>,
        stop: tokio_util::sync::CancellationToken,
    ) {
        let active = self.snapshot();
        loop {
            tokio::select! {
                biased;
                _ = stop.cancelled() => return,
                update = updates.changed() => {
                    if update.is_err() { return; }
                    let snapshot = Arc::clone(&updates.borrow_and_update());
                    log::debug!(event = "routing.worker_updated", worker = thread::current().name().unwrap_or("proxy"), revision = snapshot.revision; "worker adopted routing configuration");
                    active.replace(snapshot);
                }
            }
        }
    }
}
