//! Supervises thread-local Hyper workers, one router refresher, and the admin service.

mod body;
mod calendar;
#[cfg(test)]
mod capacity_tests;
mod client_ip;
#[cfg(test)]
mod client_ip_tests;
#[cfg(test)]
mod conformance;
mod descriptors;
#[cfg(test)]
mod discovery_tests;
#[cfg(test)]
mod fixtures;
mod hello;
mod http;
mod logging;
mod memory;
mod middleware;
#[cfg(test)]
mod persistence_tests;
mod pipeline;
mod plugins;
mod registry;
mod repeats;
mod routing;
#[cfg(test)]
mod streaming_tests;
#[cfg(test)]
mod tests;
mod tls;
mod tunnel;
mod upstream;
mod worker;

use registry::Registry;
use routing::{Reload, Snapshot};
use std::{
    io,
    net::{SocketAddr, TcpListener as StdListener},
    pin::pin,
    sync::Arc,
};
use tokio::{net::TcpListener, signal, sync::watch, task::LocalSet};
use tokio_util::sync::CancellationToken;
use upstream::dns::{self, AddressBook, SystemResolver};
use vanguard_config::{DatabaseConfig, InstanceConfig, ProxyConfig};

/// One arena shared by every worker thread, small per-thread caches, and freed pages
/// returned to the system after a second (Hero's `lean` profile); see `design.md`.
#[hero::main(memory = "lean")]
fn main() -> io::Result<()> {
    logging::setup()?;
    let served = serve_from_env();
    if let Err(error) = &served {
        log::error!(event = "gateway.failed", error:% = error; "gateway stopped with an error");
    }
    // Hand the last records, including the one above, to the log sink before exiting.
    log::logger().flush();
    served
}

fn serve_from_env() -> io::Result<()> {
    let mut config = ProxyConfig::from_env()?;
    open_file_limit(&mut config)?;
    let instance = InstanceConfig::from_env()?;
    let database = DatabaseConfig::for_proxy()
        .map_err(|_| io::Error::other("invalid proxy database configuration"))?;
    let migrations = DatabaseConfig::for_startup_migrations(config.admin_addr.is_some())?;
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            if let Some(migrations) = migrations {
                let connection =
                    vanguard_postgres::connect(&migrations)
                        .await
                        .map_err(|error| {
                            io::Error::other(format!(
                                "could not connect to PostgreSQL for startup migrations: {error}"
                            ))
                        })?;
                vanguard_postgres::migrations::apply_pending(&connection)
                    .await
                    .map_err(|error| {
                        io::Error::other(format!(
                            "could not apply PostgreSQL startup migrations: {error}"
                        ))
                    })?;
                log::info!(event = "database.migrated"; "PostgreSQL migrations are up to date");
            }
            let groups = config
                .ports
                .iter()
                .map(|port| port.group.clone())
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect::<Vec<_>>();
            let (snapshot, reload) = Reload::start_with_groups(&database, &groups).await?;
            // Resolve replica host names before serving so the first requests can use them.
            let addresses =
                AddressBook::refresh(&AddressBook::default(), &snapshot, &SystemResolver).await;
            let gateway = Gateway::bind(&config).await?;
            let gateway_id = uuid::Uuid::new_v4().to_string();
            let gateway_details = vanguard_admin::GatewayDetails {
                id: gateway_id,
                endpoints: gateway.endpoints()?,
                development: vanguard_config::development_enabled()?,
            };
            let registry = Registry::prepare(
                &instance,
                &database,
                gateway.proxy_addr()?,
                gateway.https_addr()?,
            )
            .await;
            gateway
                .register(registry)
                .serve_with_details(
                    snapshot,
                    addresses,
                    Some(reload),
                    gateway_details,
                    shutdown_signal(),
                )
                .await
        })
}

/// Raises the open-file limit to what the connection limit needs. When the hard limit
/// cannot hold the client connections, lowers the default connection limit to fit, or stops
/// for an explicit `VANGUARD_MAX_CONNECTIONS`.
fn open_file_limit(config: &mut ProxyConfig) -> io::Result<()> {
    let requested = config.max_connections.get();
    let workers = config.proxy_workers.get();
    let limit = if config.max_connections_explicit {
        descriptors::ConnectionLimit::Explicit(requested)
    } else {
        descriptors::ConnectionLimit::Default(requested)
    };
    let limits = descriptors::ensure(limit, workers)?;
    let connections = limits.max_connections;
    if let Some(default) = limits.lowered_from {
        log::warn!(event = "gateway.max_connections_lowered", max_connections = connections, default = default, soft = limits.soft, hard = limits.hard; "the open-file limit cannot hold the default client connections; serving fewer. Raise the hard limit (ulimit -n) or set VANGUARD_MAX_CONNECTIONS");
        config.max_connections =
            std::num::NonZeroUsize::new(connections).expect("at least one per worker");
    }
    if limits.soft < limits.needed {
        log::warn!(event = "gateway.open_file_limit", soft = limits.soft, hard = limits.hard, needed = limits.needed, max_connections = connections; "the open-file limit covers the client connections but not an upstream connection for each; raise the hard limit (ulimit -n) or lower VANGUARD_MAX_CONNECTIONS");
    } else if limits.soft != limits.previous {
        log::info!(event = "gateway.open_file_limit", soft = limits.soft, previous = limits.previous, hard = limits.hard, max_connections = connections; "raised the open-file limit for the connection limit");
    }
    Ok(())
}

/// Every listener is bound before any begins serving requests.
struct Gateway {
    proxy: Vec<(StdListener, Box<str>)>,
    admin: Option<TcpListener>,
    https: Option<Https>,
    /// Trust for `https` and `grpcs` replicas, shared by every worker.
    upstream_tls: Arc<upstream::tls::UpstreamTls>,
    /// Proxies whose `X-Forwarded-For` names the client, shared by every worker.
    trusted_proxies: Arc<vanguard_config::TrustedProxies>,
    /// This instance's row in the proxy instance registry, when it registers.
    registry: Option<Registry>,
    workers: usize,
    /// Client connections across the proxy listeners (`VANGUARD_MAX_CONNECTIONS`).
    max_connections: std::num::NonZeroUsize,
}

/// The bound HTTPS socket, the TLS configuration built from validated certificates, and
/// what reloads them.
struct Https {
    sockets: Vec<(StdListener, Box<str>)>,
    config: Arc<rustls::ServerConfig>,
    settings: vanguard_config::TlsListenerConfig,
    reloads: tls::ReloadTriggers,
}

impl Gateway {
    async fn bind(config: &ProxyConfig) -> io::Result<Self> {
        // HTTPS needs a valid certificate set, the default included, before anything binds.
        let tls_config = match &config.tls.listener {
            Some(https) => Some(tls::server_config(Arc::new(tls::CertificateStore::load(
                https,
            )?))?),
            None => None,
        };
        let mut configured_ports = config.ports.clone();
        // Keep direct test and embedding callers that construct ProxyConfig with only
        // `proxy_addr` working while the environment-driven path uses `PORTS`.
        if configured_ports.len() == 1
            && configured_ports[0].addr == SocketAddr::from(([127, 0, 0, 1], 8000))
            && config.proxy_addr != configured_ports[0].addr
        {
            configured_ports[0].addr = config.proxy_addr;
        }
        if !configured_ports.iter().any(|port| port.tls)
            && let Some(listener) = &config.tls.listener
        {
            configured_ports.push(vanguard_config::ProxyPort::new(
                listener.addr,
                "public",
                true,
            ));
        }
        let mut proxy = Vec::new();
        let mut https_sockets = Vec::new();
        for port in &configured_ports {
            let socket = bind("proxy", port.addr).await?.into_std()?;
            if port.tls {
                https_sockets.push((socket, port.group.clone().into_boxed_str()));
            } else {
                proxy.push((socket, port.group.clone().into_boxed_str()));
            }
        }
        let https = match (tls_config, &config.tls.listener) {
            (Some(config), Some(https)) if !https_sockets.is_empty() => Some(Https {
                sockets: https_sockets,
                config,
                settings: https.clone(),
                reloads: tls::ReloadTriggers::Hangup,
            }),
            (None, _) if !https_sockets.is_empty() => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "PORTS contains TLS ports but TLS is disabled",
                ));
            }
            _ => None,
        };
        let upstream_tls = Arc::new(upstream::tls::UpstreamTls::new(
            config.tls.upstream_ca_bundle.as_deref(),
        )?);
        Ok(Self {
            https,
            upstream_tls,
            trusted_proxies: Arc::new(config.trusted_proxies.clone()),
            proxy,
            admin: match config.admin_addr {
                Some(addr) => Some(bind("admin", addr).await?),
                None => None,
            },
            workers: config.proxy_workers.get(),
            max_connections: config.max_connections,
            registry: None,
        })
    }

    /// Keeps this instance in the proxy instance registry while it serves.
    fn register(mut self, registry: Option<Registry>) -> Self {
        self.registry = registry;
        self
    }

    fn proxy_addr(&self) -> io::Result<SocketAddr> {
        self.proxy
            .first()
            .map(|(socket, _)| socket.local_addr())
            .transpose()?
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "PORTS must include a cleartext proxy port",
                )
            })
    }

    /// Reloads certificates on these requests instead of `SIGHUP`.
    #[cfg(test)]
    fn reload_certificates_on(
        mut self,
        requests: tokio::sync::mpsc::Receiver<tls::reload::ReloadRequest>,
    ) -> Self {
        if let Some(https) = &mut self.https {
            https.reloads = tls::ReloadTriggers::Requests(requests);
        }
        self
    }

    fn https_addr(&self) -> io::Result<Option<SocketAddr>> {
        self.https
            .as_ref()
            .and_then(|https| https.sockets.first().map(|(socket, _)| socket.local_addr()))
            .transpose()
    }

    fn admin_addr(&self) -> io::Result<Option<SocketAddr>> {
        self.admin.as_ref().map(TcpListener::local_addr).transpose()
    }

    fn endpoints(&self) -> io::Result<Vec<vanguard_admin::GatewayEndpoint>> {
        let mut endpoints = Vec::new();
        for (socket, group) in &self.proxy {
            endpoints.push(vanguard_admin::GatewayEndpoint {
                group: group.to_string(),
                address: socket.local_addr()?.to_string(),
                tls: false,
            });
        }
        if let Some(https) = &self.https {
            for (socket, group) in &https.sockets {
                endpoints.push(vanguard_admin::GatewayEndpoint {
                    group: group.to_string(),
                    address: socket.local_addr()?.to_string(),
                    tls: true,
                });
            }
        }
        Ok(endpoints)
    }

    /// Keeps admin and database I/O on the supervisor while workers own proxy connections.
    #[allow(dead_code)]
    async fn serve(
        self,
        snapshot: Snapshot,
        addresses: AddressBook,
        reload: Option<Reload>,
        shutdown: impl Future<Output = io::Result<()>>,
    ) -> io::Result<()> {
        let details = vanguard_admin::GatewayDetails {
            id: uuid::Uuid::new_v4().to_string(),
            endpoints: self.endpoints()?,
            development: false,
        };
        self.serve_with_details(snapshot, addresses, reload, details, shutdown)
            .await
    }

    async fn serve_with_details(
        mut self,
        snapshot: Snapshot,
        addresses: AddressBook,
        reload: Option<Reload>,
        gateway_details: vanguard_admin::GatewayDetails,
        shutdown: impl Future<Output = io::Result<()>>,
    ) -> io::Result<()> {
        let proxy = self.proxy_addr()?;
        let admin = self.admin_addr()?;
        if let Some(admin) = admin {
            log::info!(event = "gateway.start", proxy_addr:% = proxy, admin_addr:% = admin, workers = self.workers, max_connections = self.max_connections.get(); "gateway listeners bound");
        } else {
            log::info!(event = "gateway.start", proxy_addr:% = proxy, workers = self.workers, max_connections = self.max_connections.get(); "proxy listener bound (admin disabled)");
        }
        // Unset `VANGUARD_PROXY_WORKERS` follows this count; without a cgroup CPU quota a
        // container reports the host's CPUs.
        let available = std::thread::available_parallelism().map_or(0, usize::from);
        log::debug!(event = "gateway.workers", workers = self.workers, available_parallelism = available; "proxy worker count");
        if let Some(https) = self.https_addr()? {
            log::info!(event = "gateway.https_start", https_addr:% = https; "HTTPS listener bound");
        }
        log_trusted_proxies(&self.trusted_proxies);
        // Workers read the TLS configuration per connection; reloads replace it here.
        let cleartext = std::mem::take(&mut self.proxy);
        let (certificate_reloads, https) = match self.https.take() {
            Some(Https {
                sockets,
                config,
                settings,
                reloads,
            }) => {
                // Managed certificates come with the routing snapshot; serve them from
                // the first connection.
                let config = if snapshot.certificates().is_empty() {
                    config
                } else {
                    tls::server_config(Arc::new(tls::CertificateStore::build(
                        &settings,
                        snapshot.certificates(),
                    )?))?
                };
                let (configs, receiver) = watch::channel(config);
                let proxy_listeners = cleartext
                    .into_iter()
                    .map(|(socket, group)| worker::ProxyListener {
                        socket,
                        group,
                        tls: false,
                        configs: None,
                    })
                    .chain(
                        sockets
                            .into_iter()
                            .map(|(socket, group)| worker::ProxyListener {
                                socket,
                                group: group.clone(),
                                tls: true,
                                configs: Some(receiver.clone()),
                            }),
                    )
                    .collect::<Vec<_>>();
                (Some((settings, configs, reloads)), Some(proxy_listeners))
            }
            None => (
                None,
                Some(
                    cleartext
                        .into_iter()
                        .map(|(socket, group)| worker::ProxyListener {
                            socket,
                            group,
                            tls: false,
                            configs: None,
                        })
                        .collect(),
                ),
            ),
        };

        LocalSet::new()
            .run_until(async move {
                let stop = CancellationToken::new();
                let _stop_on_exit = stop.clone().drop_guard();
                // Cancelled on a shutdown signal before draining, or with `stop`.
                let leave = stop.child_token();
                let mut registration = self
                    .registry
                    .map(|registry| tokio::task::spawn_local(registry.run(leave.clone())));
                let (snapshots, updates) = watch::channel(Arc::new(snapshot));
                let (address_book, address_updates) = watch::channel(Arc::new(addresses));
                let resolving = snapshots.subscribe();
                let rate_limits = snapshots.subscribe();
                let certificate_snapshots = snapshots.subscribe();
                let readiness_snapshots = snapshots.subscribe();
                let readiness_addresses = address_book.subscribe();
                let (readiness_updates, readiness_view) =
                    watch::channel(Arc::new(crate::upstream::readiness::Observations::default()));
                let readiness_for_admin = readiness_updates.subscribe();
                let mut workers = worker::Workers::default();
                if let Err(error) = workers.start(
                    https.expect("proxy listeners"),
                    worker::WorkerSettings {
                        upstream_tls: Arc::clone(&self.upstream_tls),
                        trusted_proxies: self.trusted_proxies,
                        max_connections: self.max_connections,
                        development: gateway_details.development,
                    },
                    self.workers,
                    worker::Updates {
                        snapshots: updates,
                        addresses: address_updates,
                        readiness: readiness_view,
                    },
                    &stop,
                ) {
                    stop.cancel();
                    let _ = workers.wait(&stop).await;
                    return Err(error);
                }
                let mut listeners = pin!(async {
                    let (workers, admin, (), (), (), (), (), ()) = tokio::join!(
                        workers.wait(&stop),
                        async {
                            let result = match self.admin {
                                Some(admin) => {
                                    vanguard_admin::serve_with_gateway(
                                        admin,
                                        stop.clone(),
                                        gateway_details.clone(),
                                        Some(std::rc::Rc::new(move |probe| {
                                            readiness_for_admin.borrow().report(probe)
                                        })),
                                    )
                                    .await
                                }
                                None => Ok(()),
                            };
                            if result.is_err() {
                                stop.cancel();
                            }
                            result
                        },
                        crate::upstream::readiness::run(
                            readiness_snapshots,
                            readiness_addresses,
                            readiness_updates,
                            Arc::clone(&self.upstream_tls),
                            stop.clone(),
                        ),
                        async {
                            if let Some(reload) = reload {
                                reload.run(snapshots, stop.clone()).await;
                            } else {
                                stop.cancelled().await;
                            }
                        },
                        dns::run(resolving, address_book, stop.clone()),
                        crate::plugins::rate_limiting::warn_per_worker_limits(
                            rate_limits,
                            self.workers,
                            stop.clone(),
                        ),
                        memory::release_free_heap(stop.clone()),
                        async {
                            match certificate_reloads {
                                Some((settings, configs, reloads)) => {
                                    tls::follow_reloads(
                                        settings,
                                        configs,
                                        reloads,
                                        certificate_snapshots,
                                        stop.clone(),
                                    )
                                    .await;
                                }
                                None => stop.cancelled().await,
                            }
                        },
                    );
                    workers.and(admin)
                });

                let outcome = tokio::select! {
                    result = &mut listeners => result,
                    result = shutdown => {
                        // Leave the registry first, so clients that refresh while this
                        // instance drains already skip it.
                        if let Some(registration) = registration.take() {
                            leave.cancel();
                            let _ = registration.await;
                        }
                        stop.cancel();
                        listeners.await.and(result)
                    }
                };
                // Stopped for another reason: finish leaving before the runtime ends.
                if let Some(registration) = registration {
                    leave.cancel();
                    let _ = registration.await;
                }
                outcome
            })
            .await?;

        log::info!(event = "gateway.stop"; "gateway listeners stopped");
        Ok(())
    }
}

/// Names the trusted proxies once at startup; nothing for the default empty list. A
/// network with prefix length 0 lets every client of its family choose its client IP.
fn log_trusted_proxies(trusted: &vanguard_config::TrustedProxies) {
    if trusted.is_empty() {
        return;
    }
    let networks = trusted
        .networks()
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(",");
    if trusted.trusts_a_whole_family() {
        log::warn!(event = "proxy.trusted_proxies", networks:% = networks; "a trusted network covers a whole address family; any client in it can choose its client IP");
    } else {
        log::info!(event = "proxy.trusted_proxies", networks:% = networks; "taking the client IP from X-Forwarded-For sent by these proxies");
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
