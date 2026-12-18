//! Cosin-style socket workers, each with a local Tokio runtime and routing state.

use crate::{
    http,
    pipeline::RequestPipeline,
    routing::{Router, Snapshot},
    upstream::{dns::AddressBook, readiness::Observations, tls::UpstreamTls},
};
use futures_util::{StreamExt, stream::FuturesUnordered};
use std::{io, net::TcpListener as StdListener, num::NonZeroUsize, rc::Rc, sync::Arc, thread};
use tokio::{
    net::TcpListener,
    sync::{oneshot, watch},
    task::LocalSet,
};
use tokio_util::sync::CancellationToken;
use vanguard_config::TrustedProxies;
use vanguard_connection::listener::ConnectionBudget;

/// Immutable settings every worker shares.
#[derive(Clone)]
pub struct WorkerSettings {
    /// Development-only diagnostics for local debugging.
    pub development: bool,
    /// Trust for `https` and `grpcs` replicas.
    pub upstream_tls: Arc<UpstreamTls>,
    /// Proxies whose `X-Forwarded-For` names the client (`VANGUARD_TRUSTED_IPS`).
    pub trusted_proxies: Arc<TrustedProxies>,
    /// Client connections the instance holds open at once (`VANGUARD_MAX_CONNECTIONS`),
    /// across its listeners, divided among the workers.
    pub max_connections: NonZeroUsize,
}

/// Configuration each worker follows: routing snapshots and resolved replica addresses.
#[derive(Clone)]
pub struct Updates {
    pub snapshots: watch::Receiver<Arc<Snapshot>>,
    pub addresses: watch::Receiver<Arc<AddressBook>>,
    pub readiness: watch::Receiver<Arc<Observations>>,
}

/// One proxy listener's socket and transport metadata.
pub struct ProxyListener {
    pub socket: StdListener,
    pub group: Box<str>,
    pub tls: bool,
    pub configs: Option<watch::Receiver<Arc<rustls::ServerConfig>>>,
}

impl ProxyListener {
    fn try_clone(&self) -> io::Result<Self> {
        Ok(Self {
            socket: self.socket.try_clone()?,
            group: self.group.clone(),
            tls: self.tls,
            configs: self.configs.clone(),
        })
    }
}

#[derive(Default)]
pub struct Workers {
    exits: FuturesUnordered<oneshot::Receiver<io::Result<()>>>,
}

impl Workers {
    pub fn start(
        &mut self,
        listeners: Vec<ProxyListener>,
        settings: WorkerSettings,
        count: usize,
        updates: Updates,
        stop: &CancellationToken,
    ) -> io::Result<()> {
        let limit = settings.max_connections.get();
        if !(1..=limit).contains(&count) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid proxy worker count",
            ));
        }
        for index in 0..count {
            let listeners = listeners
                .iter()
                .map(ProxyListener::try_clone)
                .collect::<io::Result<Vec<_>>>()?;
            let settings = settings.clone();
            let updates = updates.clone();
            let stop = stop.clone();
            let limit = worker_share(limit, count, index);
            let (done, result) = oneshot::channel();
            thread::Builder::new()
                .name(format!("vanguard-proxy-{index}"))
                .spawn(move || {
                    let result = run(listeners, settings, updates, stop, limit);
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

/// Worker `index`'s part of an instance limit divided among `count` workers: equal parts,
/// the first workers taking one more each until the remainder is used.
fn worker_share(limit: usize, count: usize, index: usize) -> usize {
    limit / count + usize::from(index < limit % count)
}

fn run(
    listeners: Vec<ProxyListener>,
    settings: WorkerSettings,
    mut updates: Updates,
    stop: CancellationToken,
    limit: usize,
) -> io::Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    LocalSet::new().block_on(&runtime, async {
        let listeners = listeners
            .into_iter()
            .map(|listener| {
                Ok::<_, io::Error>((
                    listener.group,
                    listener.tls,
                    TcpListener::from_std(listener.socket)?,
                    listener.configs,
                ))
            })
            .collect::<io::Result<Vec<_>>>()?;
        let router = Router::new(Arc::clone(&updates.snapshots.borrow_and_update()));
        router.replace_addresses(Arc::clone(&updates.addresses.borrow_and_update()));
        router.replace_upstream_tls(settings.upstream_tls);
        let pipeline = Rc::new(
            RequestPipeline::new(router.clone())
                .map_err(io::Error::other)?
                .with_trusted_proxies(settings.trusted_proxies)
                .with_development(settings.development),
        );
        log::debug!(event = "proxy.worker_started", worker = thread::current().name().unwrap_or("proxy"), connection_limit = limit; "proxy worker started");
        // Both listeners count against the worker's one share of the instance limit.
        let budget = ConnectionBudget::new(limit);
        let serves = listeners.into_iter().map(|(group, tls, socket, configs)| {
            let stop = stop.clone();
            let pipeline = Rc::clone(&pipeline);
            let budget = Rc::clone(&budget);
            async move {
                let transport = if tls {
                    http::Transport::Tls(configs.expect("TLS listener has a configuration"))
                } else {
                    http::Transport::Cleartext
                };
                http::serve(socket, stop, pipeline, budget, group, transport).await
            }
        });
        let serve = async move {
            futures_util::future::try_join_all(serves).await.map(|_| ())
        };
        let follow = router.follow(updates, stop.clone());
        let maintain = crate::upstream::maintain(router.world());
        tokio::pin!(serve);
        tokio::select! {
            result = &mut serve => result,
            // `follow` returns on stop; `maintain` never does.
            _ = async { tokio::select! { () = follow => {}, () = maintain => {} } } => serve.await,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::worker_share;

    fn shares(limit: usize, count: usize) -> Vec<usize> {
        (0..count)
            .map(|index| worker_share(limit, count, index))
            .collect()
    }

    #[test]
    fn the_instance_limit_is_divided_among_the_workers() {
        assert_eq!(shares(1_024, 1), [1_024]);
        assert_eq!(shares(1_024, 4), [256; 4]);
        assert_eq!(shares(1_024, 3), [342, 341, 341]);
        assert_eq!(shares(10, 4), [3, 3, 2, 2]);
        assert_eq!(shares(32, 32), [1; 32]);
        for (limit, count) in [(1_024, 12), (4_096, 32), (33, 32), (1, 1), (1 << 20, 7)] {
            let shares = shares(limit, count);
            assert_eq!(shares.iter().sum::<usize>(), limit, "{limit} / {count}");
            assert!(shares.iter().all(|&share| share >= 1));
            assert!(shares.iter().max().unwrap() - shares.iter().min().unwrap() <= 1);
        }
    }
}
