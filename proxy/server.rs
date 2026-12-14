//! Runs the Hyper proxy and Actix Web admin listeners on one local runtime.

mod http;
#[cfg(test)]
mod tests;

use std::{io, net::SocketAddr, pin::pin};
use tokio::{net::TcpListener, signal, task::LocalSet};
use tokio_util::sync::CancellationToken;
use vanguard_config::ProxyConfig;

fn main() -> io::Result<()> {
    hero::logger::setup();
    let config = ProxyConfig::from_env()?;
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async { Gateway::bind(&config).await?.serve(shutdown_signal()).await })
}

/// Both listeners are bound before either begins serving requests.
struct Gateway {
    proxy: TcpListener,
    admin: Option<TcpListener>,
}

impl Gateway {
    async fn bind(config: &ProxyConfig) -> io::Result<Self> {
        Ok(Self {
            proxy: bind("proxy", config.proxy_addr).await?,
            admin: match config.admin_addr {
                Some(addr) => Some(bind("admin", addr).await?),
                None => None,
            },
        })
    }

    fn proxy_addr(&self) -> io::Result<SocketAddr> {
        self.proxy.local_addr()
    }

    fn admin_addr(&self) -> io::Result<Option<SocketAddr>> {
        self.admin.as_ref().map(TcpListener::local_addr).transpose()
    }

    /// Runs both listeners on the calling thread until shutdown or a listener failure.
    async fn serve(self, shutdown: impl Future<Output = io::Result<()>>) -> io::Result<()> {
        let proxy = self.proxy_addr()?;
        let admin = self.admin_addr()?;
        if let Some(admin) = admin {
            log::info!(event = "gateway.start", proxy_addr:% = proxy, admin_addr:% = admin; "gateway listeners bound");
        } else {
            log::info!(event = "gateway.start", proxy_addr:% = proxy; "proxy listener bound (admin disabled)");
        }

        LocalSet::new()
            .run_until(async move {
                let stop = CancellationToken::new();
                let mut listeners = pin!(async {
                    tokio::try_join!(http::serve(self.proxy, stop.clone()), async {
                        match self.admin {
                            Some(admin) => vanguard_admin::serve(admin, stop.clone()).await,
                            None => Ok(()),
                        }
                    },)?;
                    Ok(())
                });

                tokio::select! {
                    result = &mut listeners => result,
                    result = shutdown => {
                        stop.cancel();
                        listeners.await?;
                        result
                    }
                }
            })
            .await?;

        log::info!(event = "gateway.stop"; "gateway listeners stopped");
        Ok(())
    }
}

async fn bind(name: &str, addr: SocketAddr) -> io::Result<TcpListener> {
    TcpListener::bind(addr).await.map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("could not bind {name} listener at {addr}: {error}"),
        )
    })
}

async fn shutdown_signal() -> io::Result<()> {
    #[cfg(unix)]
    {
        let mut terminate = signal::unix::signal(signal::unix::SignalKind::terminate())?;
        tokio::select! {
            result = signal::ctrl_c() => result,
            _ = terminate.recv() => Ok(()),
        }
    }

    #[cfg(not(unix))]
    signal::ctrl_c().await
}
