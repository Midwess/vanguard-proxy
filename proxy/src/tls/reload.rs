//! Certificate reloads: on `SIGHUP`, load and validate the configured files again and
//! publish the new set to every worker. A failed reload keeps the active set in service.

use super::{CertificateStore, server_config};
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

/// Reloads on each trigger until `stop`.
pub async fn follow(
    settings: TlsListenerConfig,
    configs: watch::Sender<Arc<ServerConfig>>,
    triggers: ReloadTriggers,
    stop: CancellationToken,
) {
    match triggers {
        ReloadTriggers::Hangup => on_hangup(&settings, &configs, &stop).await,
        ReloadTriggers::Requests(mut requests) => loop {
            tokio::select! {
                () = stop.cancelled() => return,
                request = requests.recv() => match request {
                    Some(done) => {
                        let _ = done.send(reload(&settings, &configs));
                    }
                    None => return stop.cancelled().await,
                },
            }
        },
    }
}

#[cfg(unix)]
async fn on_hangup(
    settings: &TlsListenerConfig,
    configs: &watch::Sender<Arc<ServerConfig>>,
    stop: &CancellationToken,
) {
    use tokio::signal::unix::{SignalKind, signal};
    let mut hangups = match signal(SignalKind::hangup()) {
        Ok(hangups) => hangups,
        Err(error) => {
            log::error!(event = "tls.reload_unavailable", error:% = error; "cannot listen for SIGHUP; certificates will not reload");
            return stop.cancelled().await;
        }
    };
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            received = hangups.recv() => match received {
                Some(()) => {
                    let _ = reload(settings, configs);
                }
                None => return stop.cancelled().await,
            },
        }
    }
}

#[cfg(not(unix))]
async fn on_hangup(
    _: &TlsListenerConfig,
    _: &watch::Sender<Arc<ServerConfig>>,
    stop: &CancellationToken,
) {
    stop.cancelled().await;
}

/// Validates the whole set before publishing it; errors name files, never key material.
fn reload(
    settings: &TlsListenerConfig,
    configs: &watch::Sender<Arc<ServerConfig>>,
) -> io::Result<()> {
    let loaded = CertificateStore::load(settings).and_then(|store| server_config(Arc::new(store)));
    match loaded {
        Ok(config) => {
            configs.send_replace(config);
            log::info!(event = "tls.certificates_reloaded", certificates = settings.certificates.len() + 1; "HTTPS certificates reloaded");
            Ok(())
        }
        Err(error) => {
            log::error!(event = "tls.reload_failed", error:% = error; "HTTPS certificates were not reloaded; the active set stays in service");
            Err(error)
        }
    }
}
