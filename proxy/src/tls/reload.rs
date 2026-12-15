//! Certificate reloads: rebuild the certificate set on `SIGHUP` (files), or when a new
//! routing snapshot changes the managed certificates from PostgreSQL, and publish it to
//! every worker. A failed reload keeps the active set in service.

use super::{CertificateStore, ManagedCertificate, server_config};
use crate::routing::Snapshot;
use rustls::ServerConfig;
use std::{io, sync::Arc};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_util::sync::CancellationToken;
use vanguard_config::TlsListenerConfig;

/// A reload request that wants to know how it went.
pub type ReloadRequest = oneshot::Sender<io::Result<()>>;

/// What asks for a certificate reload.
pub enum ReloadTriggers {
    /// The process receives `SIGHUP`.
    Hangup,
    /// Requests sent by the gateway's owner, such as a test.
    #[cfg_attr(not(test), allow(dead_code))]
    Requests(mpsc::Receiver<ReloadRequest>),
}

/// The open source of reload requests.
enum Triggers {
    #[cfg(unix)]
    Hangup(tokio::signal::unix::Signal),
    Requests(mpsc::Receiver<ReloadRequest>),
    Closed,
}

impl Triggers {
    fn open(triggers: ReloadTriggers) -> Self {
        match triggers {
            #[cfg(unix)]
            ReloadTriggers::Hangup => {
                use tokio::signal::unix::{SignalKind, signal};
                match signal(SignalKind::hangup()) {
                    Ok(hangups) => Triggers::Hangup(hangups),
                    Err(error) => {
                        log::error!(event = "tls.reload_unavailable", error:% = error; "cannot listen for SIGHUP; certificate files will not reload");
                        Triggers::Closed
                    }
                }
            }
            #[cfg(not(unix))]
            ReloadTriggers::Hangup => Triggers::Closed,
            ReloadTriggers::Requests(requests) => Triggers::Requests(requests),
        }
    }

    /// The next request: `Some(None)` for a signal, `None` once the source has closed.
    async fn next(&mut self) -> Option<Option<ReloadRequest>> {
        match self {
            #[cfg(unix)]
            Triggers::Hangup(hangups) => hangups.recv().await.map(|()| None),
            Triggers::Requests(requests) => requests.recv().await.map(Some),
            Triggers::Closed => std::future::pending().await,
        }
    }
}

/// Reloads on each trigger and each change of managed certificates until `stop`.
pub async fn follow(
    settings: TlsListenerConfig,
    configs: watch::Sender<Arc<ServerConfig>>,
    triggers: ReloadTriggers,
    mut snapshots: watch::Receiver<Arc<Snapshot>>,
    stop: CancellationToken,
) {
    let mut managed = Arc::clone(snapshots.borrow_and_update().certificates());
    let mut triggers = Triggers::open(triggers);
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            request = triggers.next() => match request {
                Some(done) => {
                    let result = reload(&settings, &configs, &managed);
                    if let Some(done) = done {
                        let _ = done.send(result);
                    }
                }
                None => triggers = Triggers::Closed,
            },
            changed = snapshots.changed() => {
                if changed.is_err() {
                    return stop.cancelled().await;
                }
                let next = Arc::clone(snapshots.borrow_and_update().certificates());
                if next != managed {
                    managed = next;
                    let _ = reload(&settings, &configs, &managed);
                }
            }
        }
    }
}

/// Validates the whole set before publishing it; errors name files, never key material.
fn reload(
    settings: &TlsListenerConfig,
    configs: &watch::Sender<Arc<ServerConfig>>,
    managed: &[ManagedCertificate],
) -> io::Result<()> {
    let loaded = CertificateStore::build(settings, managed).and_then(|store| {
        let served = store.len();
        server_config(Arc::new(store)).map(|config| (config, served))
    });
    match loaded {
        Ok((config, served)) => {
            configs.send_replace(config);
            log::info!(event = "tls.certificates_reloaded", certificates = served, managed = managed.len(); "HTTPS certificates reloaded");
            Ok(())
        }
        Err(error) => {
            log::error!(event = "tls.reload_failed", error:% = error; "HTTPS certificates were not reloaded; the active set stays in service");
            Err(error)
        }
    }
}
