//! Per-worker address health: passive failure counting and active TCP probe recovery.
//!
//! Three consecutive connect failures or timeouts make an address ineligible; a response
//! head resets the count. HTTP statuses never count: a 5xx can be the application's
//! answer. Unhealthy addresses are probed over TCP, and two consecutive successful probes
//! restore them. State is per worker and survives configuration reloads.

use super::readiness::Observations;
use futures_util::future::join_all;
use std::{cell::RefCell, collections::HashMap, net::SocketAddr, time::Duration};
use tokio::{net::TcpStream, time::timeout};

const FAILURES_TO_UNHEALTHY: u8 = 3;
const PROBES_TO_HEALTHY: u8 = 2;
const PROBE_TIMEOUT: Duration = Duration::from_secs(1);
/// How often unhealthy addresses are probed.
pub const PROBE_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AddressHealth {
    /// Healthy, with recent consecutive failures.
    Failing(u8),
    /// Ineligible until enough consecutive probes succeed.
    Unhealthy { probes_passed: u8 },
}

/// Tracks only addresses with recent failures; every other address is healthy.
#[derive(Default)]
pub struct Health {
    addresses: HashMap<SocketAddr, AddressHealth>,
    readiness_required: std::collections::HashSet<SocketAddr>,
    readiness_ready: std::collections::HashSet<SocketAddr>,
}

impl Health {
    pub fn is_healthy(&self, address: SocketAddr) -> bool {
        (!self.readiness_required.contains(&address) || self.readiness_ready.contains(&address))
            && !matches!(
                self.addresses.get(&address),
                Some(AddressHealth::Unhealthy { .. })
            )
    }

    pub fn update_readiness(&mut self, observations: std::sync::Arc<Observations>) {
        let (required, ready) = observations.address_sets();
        self.readiness_required = required;
        self.readiness_ready = ready;
    }

    pub fn record_failure(&mut self, address: SocketAddr) {
        let state = self
            .addresses
            .entry(address)
            .or_insert(AddressHealth::Failing(0));
        if let AddressHealth::Failing(failures) = state {
            *failures += 1;
            if *failures >= FAILURES_TO_UNHEALTHY {
                *state = AddressHealth::Unhealthy { probes_passed: 0 };
                log::warn!(event = "upstream.address_unhealthy", address:% = address; "upstream address marked unhealthy after consecutive failures");
            }
        }
    }

    pub fn record_success(&mut self, address: SocketAddr) {
        if let Some(AddressHealth::Failing(_)) = self.addresses.get(&address) {
            self.addresses.remove(&address);
        }
    }

    fn unhealthy(&self) -> Vec<SocketAddr> {
        self.addresses
            .iter()
            .filter(|(_, state)| matches!(state, AddressHealth::Unhealthy { .. }))
            .map(|(address, _)| *address)
            .collect()
    }

    fn record_probe(&mut self, address: SocketAddr, reachable: bool) {
        let Some(AddressHealth::Unhealthy { probes_passed }) = self.addresses.get_mut(&address)
        else {
            return;
        };
        if !reachable {
            *probes_passed = 0;
            return;
        }
        *probes_passed += 1;
        if *probes_passed >= PROBES_TO_HEALTHY {
            self.addresses.remove(&address);
            log::info!(event = "upstream.address_healthy", address:% = address; "upstream address recovered");
        }
    }

    /// Consecutive failures counted against a healthy address.
    #[cfg(test)]
    pub fn failures(&self, address: SocketAddr) -> u8 {
        match self.addresses.get(&address) {
            Some(AddressHealth::Failing(failures)) => *failures,
            Some(AddressHealth::Unhealthy { .. }) => FAILURES_TO_UNHEALTHY,
            None => 0,
        }
    }

    #[cfg(test)]
    fn tracked(&self) -> usize {
        self.addresses.len()
    }
}

/// Probes every unhealthy address once, concurrently. No borrow is held while waiting.
pub async fn probe(health: &RefCell<Health>) {
    let addresses = health.borrow().unhealthy();
    if addresses.is_empty() {
        return;
    }
    let results = join_all(addresses.iter().map(|&address| async move {
        let reachable = matches!(
            timeout(PROBE_TIMEOUT, TcpStream::connect(address)).await,
            Ok(Ok(_))
        );
        (address, reachable)
    }))
    .await;
    let mut health = health.borrow_mut();
    for (address, reachable) in results {
        health.record_probe(address, reachable);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::SocketAddr;
    use tokio::task::LocalSet;

    fn address(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
    }

    #[test]
    fn three_consecutive_failures_mark_an_address_unhealthy() {
        let mut health = Health::default();
        let a = address(1);
        health.record_failure(a);
        health.record_failure(a);
        assert!(health.is_healthy(a));
        health.record_failure(a);
        assert!(!health.is_healthy(a));
        assert!(health.is_healthy(address(2)));
    }

    #[test]
    fn a_success_resets_the_count() {
        let mut health = Health::default();
        let a = address(1);
        for _ in 0..5 {
            health.record_failure(a);
            health.record_failure(a);
            health.record_success(a);
        }
        assert!(health.is_healthy(a));
        assert_eq!(health.tracked(), 0, "healthy addresses are not kept");
    }

    #[tokio::test]
    async fn two_successful_probes_restore_an_address() {
        LocalSet::new()
            .run_until(async {
                let refused = {
                    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
                    listener.local_addr().unwrap()
                };
                let mut health = Health::default();
                for _ in 0..3 {
                    health.record_failure(refused);
                }
                let cell = std::cell::RefCell::new(health);
                probe(&cell).await;
                assert!(
                    !cell.borrow().is_healthy(refused),
                    "a refused probe restored it"
                );

                let _listener = tokio::net::TcpListener::bind(refused).await.unwrap();
                probe(&cell).await;
                assert!(!cell.borrow().is_healthy(refused), "one probe restored it");
                probe(&cell).await;
                assert!(cell.borrow().is_healthy(refused));
            })
            .await;
    }
}
