//! Cosin-style socket workers, each with a local Tokio runtime and routing state.

use crate::{
    http,
    pipeline::RequestPipeline,
    routing::{Router, Snapshot},
    upstream::dns::AddressBook,
};
use futures_util::{StreamExt, stream::FuturesUnordered};
use std::{io, net::TcpListener as StdListener, rc::Rc, sync::Arc, thread};
use tokio::{
    net::TcpListener,
    sync::{oneshot, watch},
    task::LocalSet,
};
use tokio_util::sync::CancellationToken;

/// Configuration each worker follows: routing snapshots and resolved replica addresses.
#[derive(Clone)]
pub struct Updates {
    pub snapshots: watch::Receiver<Arc<Snapshot>>,
    pub addresses: watch::Receiver<Arc<AddressBook>>,
}

#[derive(Default)]
pub struct Workers {
    exits: FuturesUnordered<oneshot::Receiver<io::Result<()>>>,
}

impl Workers {
    pub fn start(
        &mut self,
        socket: StdListener,
        count: usize,
        updates: Updates,
        stop: &CancellationToken,
    ) -> io::Result<()> {
        let budget = http::MAX_CONNECTIONS;
        if !(1..=budget).contains(&count) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid proxy worker count",
            ));
        }
        for index in 0..count {
            let socket = socket.try_clone()?;
            let updates = updates.clone();
            let stop = stop.clone();
            let limit = budget / count + usize::from(index < budget % count);
            let (done, result) = oneshot::channel();
            thread::Builder::new()
                .name(format!("vanguard-proxy-{index}"))
                .spawn(move || {
                    let result = run(socket, updates, stop, limit);
                    let _ = done.send(result);
                })?;
            self.exits.push(result);
        }
        Ok(())
    }

    pub async fn wait(mut self, stop: &CancellationToken) -> io::Result<()> {
        let mut error = None;
        while let Some(result) = self.exits.next().await {
            let result = match result {
                Ok(Ok(())) if !stop.is_cancelled() => {
                    Err(io::Error::other("proxy worker stopped unexpectedly"))
                }
                Ok(result) => result,
                Err(_) => Err(io::Error::other("proxy worker panicked")),
            };
            if let Err(failure) = result {
                stop.cancel();
                error.get_or_insert(failure);
            }
        }
        error.map_or(Ok(()), Err)
    }
}

fn run(
    socket: StdListener,
    mut updates: Updates,
    stop: CancellationToken,
    limit: usize,
) -> io::Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    LocalSet::new().block_on(&runtime, async {
        let socket = TcpListener::from_std(socket)?;
        let router = Router::new(Arc::clone(&updates.snapshots.borrow_and_update()));
        router.replace_addresses(Arc::clone(&updates.addresses.borrow_and_update()));
        let pipeline = Rc::new(RequestPipeline::new(router.clone()).map_err(io::Error::other)?);
        log::debug!(event = "proxy.worker_started", worker = thread::current().name().unwrap_or("proxy"), connection_limit = limit; "proxy worker started");
        let serve = http::serve(socket, stop.clone(), pipeline, limit);
        let follow = router.follow(updates, stop);
        let maintain = crate::upstream::maintain(router.world());
        tokio::pin!(serve);
        tokio::select! {
            result = &mut serve => result,
            // `follow` returns on stop; `maintain` never does.
            _ = async { tokio::select! { () = follow => {}, () = maintain => {} } } => serve.await,
        }
    })
}
