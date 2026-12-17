//! Keeps this instance's row in the proxy instance registry while it serves, so SDK
//! clients can find it by region. An instance without a region, or without an address
//! other services can reach, serves without registering and logs why.

use std::{
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::Duration,
};
use tokio::{net::UdpSocket, time::timeout};
use tokio_util::sync::CancellationToken;
use vanguard_config::{DatabaseConfig, InstanceConfig};
use vanguard_postgres::{
    DatabaseConnection,
    instances::{self, HEARTBEAT_INTERVAL, Registration},
};

/// Bounds each registry query, so a stalled database cannot delay a stop for long.
const QUERY_TIMEOUT: Duration = Duration::from_secs(3);

pub struct Registry {
    db: DatabaseConnection,
    instance: Registration,
}

/// Why other services could not reach this instance at the address it would advertise.
#[derive(Debug, PartialEq, Eq)]
enum Unreachable {
    /// The proxy listener accepts only local connections.
    LoopbackListener,
    /// Loopback or unspecified.
    Unusable(IpAddr),
    /// An IPv6 address while the listener accepts only IPv4.
    IpFamily(IpAddr),
    /// No route to the database to learn the private address from.
    NoRoute,
}

impl std::fmt::Display for Unreachable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Unreachable::LoopbackListener => {
                f.write_str("the proxy listens on loopback; set VANGUARD_PROXY_ADDR to [::]:8000")
            }
            Unreachable::Unusable(ip) => write!(f, "{ip} is not reachable by other services"),
            Unreachable::IpFamily(ip) => write!(
                f,
                "{ip} is IPv6 but the proxy listens on IPv4 only; listen on [::]"
            ),
            Unreachable::NoRoute => f.write_str(
                "could not find this instance's private address; set VANGUARD_ADVERTISE_ADDR",
            ),
        }
    }
}

impl Registry {
    /// Prepares registration for the bound listeners, or explains in the log why this
    /// instance will not register.
    pub async fn prepare(
        config: &InstanceConfig,
        database: &DatabaseConfig,
        proxy: SocketAddr,
        https: Option<SocketAddr>,
    ) -> Option<Self> {
        let Some(region) = config.region.clone() else {
            log::info!(event = "registry.disabled", reason = "no region (set VANGUARD_REGION)"; "instance registration disabled");
            return None;
        };
        let address = match advertised(proxy, config.advertise_addr, || detect(database)).await {
            Ok(address) => address,
            Err(reason) => {
                log::warn!(event = "registry.disabled", reason:% = reason; "instance registration disabled");
                return None;
            }
        };
        let db = match vanguard_postgres::connect_lazy(database).await {
            Ok(db) => db,
            Err(error) => {
                log::warn!(event = "registry.disabled", reason:% = error; "instance registration disabled");
                return None;
            }
        };
        Some(Self::new(
            db,
            Registration {
                id: vanguard_postgres::new_id(),
                railway_replica_id: config.railway_replica_id.clone(),
                region,
                address,
                http_port: proxy.port(),
                https_port: https.map(|https| https.port()),
            },
        ))
    }

    pub fn new(db: DatabaseConnection, instance: Registration) -> Self {
        Self { db, instance }
    }

    /// Extends the lease every heartbeat until `leave` is cancelled, then deletes the row.
    /// Each query finishes before the next starts, so a heartbeat cannot recreate the row
    /// after it was deleted.
    pub async fn run(self, leave: CancellationToken) {
        match timeout(QUERY_TIMEOUT, instances::purge_expired(&self.db)).await {
            Ok(Ok(purged)) if purged > 0 => {
                log::info!(event = "registry.purged", rows = purged; "removed expired proxy instances");
            }
            Ok(Ok(_)) => {}
            Ok(Err(error)) => {
                log::warn!(event = "registry.purge_failed", error:% = error; "could not remove expired proxy instances");
            }
            Err(_) => {
                log::warn!(event = "registry.purge_failed", error = "timed out"; "could not remove expired proxy instances");
            }
        }
        let mut ticks = tokio::time::interval(HEARTBEAT_INTERVAL);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut joined = false;
        loop {
            tokio::select! {
                biased;
                () = leave.cancelled() => break,
                _ = ticks.tick() => self.heartbeat(&mut joined).await,
            }
        }
        let instance = &self.instance;
        match timeout(QUERY_TIMEOUT, instances::deregister(&self.db, &instance.id)).await {
            Ok(Ok(())) => {
                log::info!(event = "registry.left", id = instance.id.as_str(); "left the proxy instance registry");
            }
            Ok(Err(error)) => {
                log::warn!(event = "registry.leave_failed", id = instance.id.as_str(), error:% = error; "could not leave the proxy instance registry; the lease will expire");
            }
            Err(_) => {
                log::warn!(event = "registry.leave_failed", id = instance.id.as_str(), error = "timed out"; "could not leave the proxy instance registry; the lease will expire");
            }
        }
    }

    async fn heartbeat(&self, joined: &mut bool) {
        let instance = &self.instance;
        let failure = match timeout(QUERY_TIMEOUT, instances::heartbeat(&self.db, instance)).await {
            Ok(Ok(())) => {
                if !*joined {
                    *joined = true;
                    log::info!(event = "registry.joined", id = instance.id.as_str(), region = instance.region.as_str(), address:% = instance.address, http_port = instance.http_port; "joined the proxy instance registry");
                }
                return;
            }
            Ok(Err(error)) => error.to_string(),
            Err(_) => "timed out".to_owned(),
        };
        if let Some(suppressed) = crate::repeats::admit("registry.heartbeat_failed", "") {
            log::warn!(event = "registry.heartbeat_failed", id = instance.id.as_str(), suppressed = suppressed, error = failure.as_str(); "could not extend this instance's lease");
        }
    }
}

/// The address other services reach the proxy listener at: the configured one, the
/// listener's own when it is bound to one address, or the detected private address.
async fn advertised<F>(
    listener: SocketAddr,
    configured: Option<IpAddr>,
    detect: impl FnOnce() -> F,
) -> Result<IpAddr, Unreachable>
where
    F: Future<Output = io::Result<IpAddr>>,
{
    let bound = listener.ip();
    if bound.is_loopback() {
        return Err(Unreachable::LoopbackListener);
    }
    let address = match configured {
        Some(address) => address,
        None if !bound.is_unspecified() => bound,
        None => detect().await.map_err(|_| Unreachable::NoRoute)?,
    };
    if address.is_loopback() || address.is_unspecified() {
        return Err(Unreachable::Unusable(address));
    }
    if bound == IpAddr::V4(Ipv4Addr::UNSPECIFIED) && address.is_ipv6() {
        return Err(Unreachable::IpFamily(address));
    }
    Ok(address)
}

/// The local address on the route to the database. On Railway the database is on the
/// private network, so this is the instance's private address. Connecting a UDP socket
/// only selects the route; no packet is sent.
async fn detect(database: &DatabaseConfig) -> io::Result<IpAddr> {
    let (host, port) = vanguard_postgres::server_address(database)
        .ok_or_else(|| io::Error::other("the database URL has no host"))?;
    let server = tokio::net::lookup_host((host.as_str(), port))
        .await?
        .next()
        .ok_or_else(|| io::Error::other("the database host did not resolve"))?;
    let local: SocketAddr = if server.is_ipv4() {
        (Ipv4Addr::UNSPECIFIED, 0).into()
    } else {
        (std::net::Ipv6Addr::UNSPECIFIED, 0).into()
    };
    let socket = UdpSocket::bind(local).await?;
    socket.connect(server).await?;
    Ok(socket.local_addr()?.ip())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(value: &str) -> IpAddr {
        value.parse().unwrap()
    }

    async fn advertise(
        listener: &str,
        configured: Option<&str>,
        detected: &str,
    ) -> Result<IpAddr, Unreachable> {
        let detected = ip(detected);
        advertised(
            listener.parse().unwrap(),
            configured.map(ip),
            || async move { Ok(detected) },
        )
        .await
    }

    #[tokio::test]
    async fn the_advertised_address_follows_configuration_then_listener_then_route() {
        assert_eq!(
            advertise("[::]:8000", Some("fd12::5"), "fd12::9").await,
            Ok(ip("fd12::5"))
        );
        assert_eq!(
            advertise("[fd12::7]:8000", None, "fd12::9").await,
            Ok(ip("fd12::7"))
        );
        assert_eq!(
            advertise("[::]:8000", None, "fd12::9").await,
            Ok(ip("fd12::9"))
        );
        assert_eq!(
            advertise("0.0.0.0:8000", None, "10.1.2.3").await,
            Ok(ip("10.1.2.3"))
        );
    }

    #[tokio::test]
    async fn unreachable_addresses_are_refused() {
        assert_eq!(
            advertise("127.0.0.1:8000", Some("10.0.0.1"), "10.0.0.1").await,
            Err(Unreachable::LoopbackListener)
        );
        assert_eq!(
            advertise("[::]:8000", None, "::1").await,
            Err(Unreachable::Unusable(ip("::1")))
        );
        assert_eq!(
            advertise("[::]:8000", Some("0.0.0.0"), "fd12::9").await,
            Err(Unreachable::Unusable(ip("0.0.0.0")))
        );
        assert_eq!(
            advertise("0.0.0.0:8000", None, "fd12::9").await,
            Err(Unreachable::IpFamily(ip("fd12::9")))
        );
        let failed = advertised("[::]:8000".parse().unwrap(), None, || async {
            Err(io::Error::other("no route"))
        })
        .await;
        assert_eq!(failed, Err(Unreachable::NoRoute));
    }

    #[tokio::test]
    async fn detection_finds_the_local_address_toward_the_database() {
        let database = DatabaseConfig::default();
        // The local Compose database is on loopback, so the route starts there too.
        assert!(detect(&database).await.unwrap().is_loopback());
    }

    #[tokio::test]
    #[ignore = "requires a dedicated migrated PostgreSQL test database; set DATABASE_URL"]
    async fn a_serving_gateway_is_live_and_leaves_on_shutdown()
    -> Result<(), Box<dyn std::error::Error>> {
        std::env::var("DATABASE_URL")?;
        let db = vanguard_postgres::connect(&DatabaseConfig::from_env()?).await?;
        let region = format!("test-{}", vanguard_postgres::new_id());
        let gateway = crate::Gateway::bind(&vanguard_config::ProxyConfig {
            proxy_addr: ([127, 0, 0, 1], 0).into(),
            admin_addr: None,
            ..Default::default()
        })
        .await?;
        let instance = Registration {
            id: vanguard_postgres::new_id(),
            railway_replica_id: None,
            region: region.clone(),
            address: ip("10.0.0.5"),
            http_port: gateway.proxy_addr()?.port(),
            https_port: None,
        };
        let id = instance.id.clone();
        let snapshot =
            crate::routing::Snapshot::compile(vanguard_postgres::routing::SnapshotRows {
                revision: 1,
                signing_key: Some(crate::fixtures::signing_key_row()),
                ..Default::default()
            })?;
        let (shutdown, signal) = tokio::sync::oneshot::channel::<()>();
        let serving = gateway
            .register(Some(Registry::new(db.clone(), instance)))
            .serve(snapshot, Default::default(), None, async {
                let _ = signal.await;
                Ok(())
            });
        let checks = async {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            let mut live = Vec::new();
            while live.is_empty() && tokio::time::Instant::now() < deadline {
                live = instances::live(&db, Some(&region)).await.unwrap();
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let _ = shutdown.send(());
            live
        };
        let (served, live) = tokio::join!(serving, checks);
        served?;
        assert_eq!(live.len(), 1, "registered within one heartbeat");
        assert_eq!(live[0].id, id);
        assert_eq!(live[0].address, "10.0.0.5");
        // Gone at once: the lease (15 s) cannot have expired within this test.
        assert!(
            instances::live(&db, Some(&region)).await?.is_empty(),
            "the row was left behind"
        );
        Ok(())
    }
}
