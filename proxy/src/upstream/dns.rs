//! Addresses for replicas registered by host name, resolved outside the request path.
//!
//! The supervisor resolves every host name in the current snapshot and publishes an
//! immutable [`AddressBook`]; workers only read it. A failed lookup keeps the name's last
//! known addresses, so a resolver outage does not take healthy replicas away.

use crate::routing::{Dial, Replica, Snapshot};
use std::sync::Arc;
use std::{
    collections::HashMap,
    io,
    net::{IpAddr, SocketAddr},
    time::Duration,
};
use tokio::{
    sync::watch,
    time::{MissedTickBehavior, interval, timeout},
};
use tokio_util::sync::CancellationToken;

/// How long one name may take to resolve before its previous addresses are kept.
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);
/// How often the supervisor re-resolves names when the configuration does not change.
pub const REFRESH_INTERVAL: Duration = Duration::from_secs(30);

/// Turns a host name into IP addresses. DNS is a system boundary; tests substitute it.
pub trait Resolve {
    fn resolve(&self, host: &str) -> impl Future<Output = io::Result<Vec<IpAddr>>>;
}

/// The operating system's resolver (`getaddrinfo` on Tokio's blocking pool).
pub struct SystemResolver;

impl Resolve for SystemResolver {
    async fn resolve(&self, host: &str) -> io::Result<Vec<IpAddr>> {
        Ok(tokio::net::lookup_host((host, 0))
            .await?
            .map(|address| address.ip())
            .collect())
    }
}

/// Resolved addresses for every host name in one snapshot.
#[derive(Debug, Default, PartialEq)]
pub struct AddressBook {
    hosts: HashMap<Box<str>, Box<[IpAddr]>>,
}

impl AddressBook {
    /// The known addresses of `host`, sorted; empty if it never resolved.
    pub fn addresses(&self, host: &str) -> &[IpAddr] {
        self.hosts.get(host).map_or(&[], |addresses| addresses)
    }

    /// Resolves the snapshot's host names, keeping `previous` addresses for failed lookups.
    pub async fn refresh(
        previous: &AddressBook,
        snapshot: &Snapshot,
        resolver: &impl Resolve,
    ) -> AddressBook {
        let mut hosts = HashMap::new();
        for host in snapshot.dial_names() {
            if hosts.contains_key(host) {
                continue;
            }
            let resolved = match timeout(LOOKUP_TIMEOUT, resolver.resolve(host)).await {
                Ok(Ok(mut ips)) if !ips.is_empty() => {
                    ips.sort_unstable();
                    ips.dedup();
                    Some(ips.into_boxed_slice())
                }
                Ok(Ok(_)) => {
                    log::warn!(event = "upstream.dns_empty", host = host; "host name resolved to no addresses; keeping the previous ones");
                    None
                }
                Ok(Err(error)) => {
                    log::warn!(event = "upstream.dns_failed", host = host, error:% = error; "could not resolve host name; keeping the previous addresses");
                    None
                }
                Err(_) => {
                    log::warn!(event = "upstream.dns_timeout", host = host; "host name lookup timed out; keeping the previous addresses");
                    None
                }
            };
            let addresses = resolved
                .or_else(|| previous.hosts.get(host).cloned())
                .unwrap_or_default();
            hosts.insert(host.into(), addresses);
        }
        AddressBook { hosts }
    }
}

/// Re-resolves the latest snapshot's host names when it changes and on an interval,
/// publishing a new book only when an address changed.
pub async fn run(
    mut snapshots: watch::Receiver<Arc<Snapshot>>,
    book: watch::Sender<Arc<AddressBook>>,
    stop: CancellationToken,
) {
    let mut refresh = interval(REFRESH_INTERVAL);
    refresh.set_missed_tick_behavior(MissedTickBehavior::Skip);
    refresh.tick().await;
    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => return,
            changed = snapshots.changed() => if changed.is_err() { return },
            _ = refresh.tick() => {}
        }
        let snapshot = Arc::clone(&snapshots.borrow_and_update());
        let previous = Arc::clone(&book.borrow());
        let refreshed = tokio::select! {
            _ = stop.cancelled() => return,
            refreshed = AddressBook::refresh(&previous, &snapshot, &SystemResolver) => refreshed,
        };
        if refreshed != *previous {
            log::info!(event = "upstream.addresses_changed", hosts = refreshed.hosts.len(); "replica addresses changed");
            book.send_replace(Arc::new(refreshed));
        }
    }
}

#[cfg(test)]
impl<'a> FromIterator<(&'a str, Vec<IpAddr>)> for AddressBook {
    fn from_iter<T: IntoIterator<Item = (&'a str, Vec<IpAddr>)>>(entries: T) -> Self {
        Self {
            hosts: entries
                .into_iter()
                .map(|(host, ips)| (host.into(), ips.into_boxed_slice()))
                .collect(),
        }
    }
}

/// Per-worker rotation across the addresses of named replicas.
///
/// Balancing chooses a replica by weight first; this then spreads that replica's share
/// across its addresses, so more addresses never mean more traffic.
#[derive(Default)]
pub struct AddressCursors {
    next: HashMap<Box<str>, usize>,
}

impl AddressCursors {
    /// The next address of `replica` that `eligible` accepts, if any.
    pub fn next(
        &mut self,
        replica: &Replica,
        book: &AddressBook,
        mut eligible: impl FnMut(SocketAddr) -> bool,
    ) -> Option<SocketAddr> {
        let (host, port) = match &replica.destination.dial {
            Dial::Address(address) => return eligible(*address).then_some(*address),
            Dial::Name { host, port } => (host, *port),
        };
        let ips = book.addresses(host);
        let start = self.next.get(&**host).copied().unwrap_or(0);
        for offset in 0..ips.len() {
            let position = (start + offset) % ips.len();
            let address = SocketAddr::new(ips[position], port);
            if eligible(address) {
                if !self.next.contains_key(&**host) {
                    self.next.insert(host.clone(), 0);
                }
                *self.next.get_mut(&**host).expect("inserted above") = position + 1;
                return Some(address);
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        cell::RefCell,
        collections::HashMap,
        net::{IpAddr, SocketAddr},
    };
    use vanguard_postgres::{
        models::{replica_group_memberships, replica_groups, replicas},
        routing::SnapshotRows,
    };

    /// Answers from a table; names without an entry fail like an unreachable resolver.
    #[derive(Default)]
    struct TableResolver {
        answers: RefCell<HashMap<String, Vec<IpAddr>>>,
        asked: RefCell<Vec<String>>,
    }

    impl TableResolver {
        fn answer(&self, host: &str, ips: &[&str]) {
            self.answers.borrow_mut().insert(
                host.into(),
                ips.iter().map(|ip| ip.parse().unwrap()).collect(),
            );
        }
    }

    impl Resolve for TableResolver {
        async fn resolve(&self, host: &str) -> io::Result<Vec<IpAddr>> {
            self.asked.borrow_mut().push(host.into());
            self.answers
                .borrow()
                .get(host)
                .cloned()
                .ok_or_else(|| io::Error::other("no answer"))
        }
    }

    fn snapshot(urls: &[&str]) -> Snapshot {
        let mut rows = SnapshotRows {
            services: vec![crate::fixtures::service()],
            routes: vec![crate::fixtures::route()],
            replica_groups: vec![replica_groups::Model {
                id: "g".into(),
                service_id: "service".into(),
                route_id: "route".into(),
                name: "g".into(),
                priority: 0,
            }],
            signing_key: Some(crate::fixtures::signing_key_row()),
            ..Default::default()
        };
        for (index, url) in urls.iter().enumerate() {
            let id = format!("r{index}");
            rows.replicas.push(replicas::Model {
                readiness_path: None,
                service_id: "service".into(),
                id: id.clone(),
                ip: None,
                url: (*url).into(),
                weight: 1,
                ..crate::fixtures::replica()
            });
            rows.memberships.push(replica_group_memberships::Model {
                service_id: "service".into(),
                replica_id: id,
                replica_group_id: "g".into(),
            });
        }
        Snapshot::compile(rows).unwrap()
    }

    fn ips(book: &AddressBook, host: &str) -> Vec<String> {
        book.addresses(host)
            .iter()
            .map(ToString::to_string)
            .collect()
    }

    #[tokio::test]
    async fn resolves_each_named_replica_host_once() {
        let resolver = TableResolver::default();
        resolver.answer("orders.internal", &["10.0.0.2", "10.0.0.1", "10.0.0.2"]);
        let snapshot = snapshot(&[
            "http://orders.internal:8080/",
            "https://orders.internal/",
            "http://10.9.9.9:80/",
        ]);
        let book = AddressBook::refresh(&AddressBook::default(), &snapshot, &resolver).await;
        assert_eq!(ips(&book, "orders.internal"), ["10.0.0.1", "10.0.0.2"]);
        assert_eq!(*resolver.asked.borrow(), ["orders.internal"]);
    }

    #[tokio::test]
    async fn a_failed_lookup_keeps_the_previous_addresses_and_removed_names_are_dropped() {
        let resolver = TableResolver::default();
        resolver.answer("a.internal", &["10.0.0.1"]);
        resolver.answer("b.internal", &["10.0.0.2"]);
        let both = snapshot(&["http://a.internal/", "http://b.internal/"]);
        let book = AddressBook::refresh(&AddressBook::default(), &both, &resolver).await;

        resolver.answers.borrow_mut().remove("a.internal");
        resolver.answer("b.internal", &[]);
        let book = AddressBook::refresh(&book, &both, &resolver).await;
        assert_eq!(ips(&book, "a.internal"), ["10.0.0.1"]);
        assert_eq!(ips(&book, "b.internal"), ["10.0.0.2"]);

        let only_b = snapshot(&["http://b.internal/"]);
        let book = AddressBook::refresh(&book, &only_b, &resolver).await;
        assert!(ips(&book, "a.internal").is_empty());
    }

    #[tokio::test]
    async fn the_system_resolver_finds_localhost() {
        let ips = SystemResolver.resolve("localhost").await.unwrap();
        assert!(ips.iter().any(IpAddr::is_loopback), "{ips:?}");
    }

    #[test]
    fn rotates_across_a_replicas_addresses() {
        let snapshot = snapshot(&["http://orders.internal:8080/"]);
        let book = AddressBook::from_iter([(
            "orders.internal",
            vec!["10.0.0.1".parse().unwrap(), "10.0.0.2".parse().unwrap()],
        )]);
        let replica = snapshot_replica(&snapshot);
        let mut cursors = AddressCursors::default();
        let dialed: Vec<SocketAddr> = (0..4)
            .map(|_| cursors.next(replica, &book, |_| true).unwrap())
            .collect();
        assert_eq!(
            dialed,
            [
                "10.0.0.1:8080",
                "10.0.0.2:8080",
                "10.0.0.1:8080",
                "10.0.0.2:8080"
            ]
            .map(|address| address.parse::<SocketAddr>().unwrap())
        );
        assert_eq!(
            cursors.next(replica, &book, |address| address.ip().to_string()
                != "10.0.0.1"),
            Some("10.0.0.2:8080".parse().unwrap())
        );
        assert_eq!(
            cursors.next(replica, &AddressBook::default(), |_| true),
            None
        );
    }

    fn snapshot_replica(snapshot: &Snapshot) -> &crate::routing::Replica {
        snapshot.replicas().first().unwrap()
    }
}
