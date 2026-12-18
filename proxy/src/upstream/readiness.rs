//! Probes run once per gateway instance. Workers receive immutable observations alongside
//! the routing snapshot and only select addresses that passed a configured probe.

use super::{dns::AddressBook, readiness_probe, tls::UpstreamTls};
use crate::routing::Snapshot;
use futures_util::{StreamExt, stream};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use vanguard_admin::ReadinessObservation;
use vanguard_postgres::replicas::ReadinessProbe;

const PROBE_INTERVAL: Duration = Duration::from_secs(5);
const MAX_CONCURRENT_REPLICAS: usize = 8;

#[derive(Default)]
pub struct Observations(HashMap<ReadinessProbe, Observation>);

struct Observation {
    result: readiness_probe::ProbeResult,
    checked_at_ms: u64,
}

impl Observations {
    pub fn address_sets(
        &self,
    ) -> (
        std::collections::HashSet<SocketAddr>,
        std::collections::HashSet<SocketAddr>,
    ) {
        let mut required = std::collections::HashSet::new();
        let mut ready = std::collections::HashSet::new();
        for record in self.0.values() {
            required.extend(record.result.checked.iter().copied());
            ready.extend(record.result.ready.iter().copied());
        }
        (required, ready)
    }
    pub fn report(&self, probe: &ReadinessProbe) -> Option<ReadinessObservation> {
        let record = self.0.get(probe)?;
        Some(ReadinessObservation {
            ready: !record.result.ready.is_empty(),
            address: record.result.address,
            reason: record.result.reason,
            checked_at_ms: record.checked_at_ms,
        })
    }
}

pub async fn run(
    mut snapshots: watch::Receiver<Arc<Snapshot>>,
    addresses: watch::Receiver<Arc<AddressBook>>,
    observations: watch::Sender<Arc<Observations>>,
    tls: Arc<UpstreamTls>,
    stop: CancellationToken,
) {
    loop {
        let snapshot = snapshots.borrow_and_update().clone();
        if snapshot.readiness_targets().next().is_none() {
            if !observations.borrow().0.is_empty() {
                observations.send_replace(Arc::default());
            }
            tokio::select! {
                () = stop.cancelled() => return,
                result = snapshots.changed() => if result.is_err() { return; },
            }
            continue;
        }

        let book = addresses.borrow().clone();
        let tls = &*tls;
        let snapshot = &*snapshot;
        let checks = stream::iter(snapshot.readiness_targets().map(|(target, destination)| {
            let book = &*book;
            async move {
                let probe = &target.probe;
                let result = match snapshot.signing_key() {
                    Some(key) => {
                        readiness_probe::check(
                            destination,
                            &probe.path,
                            snapshot.signed_service(target.service),
                            &probe.replica_id,
                            key,
                            book,
                            tls,
                        )
                        .await
                    }
                    None => readiness_probe::ProbeResult {
                        checked: readiness_probe::addresses(destination, book),
                        ready: Vec::new(),
                        address: None,
                        reason: Some("no_signing_key"),
                    },
                };
                let since_epoch = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default();
                let checked_at_ms = u64::try_from(since_epoch.as_millis()).unwrap_or(u64::MAX);
                (
                    probe.clone(),
                    Observation {
                        result,
                        checked_at_ms,
                    },
                )
            }
        }))
        .buffer_unordered(MAX_CONCURRENT_REPLICAS);
        let next = tokio::select! {
            () = stop.cancelled() => return,
            next = checks.collect::<HashMap<_, _>>() => next,
        };
        {
            let previous = observations.borrow();
            for (target, record) in &next {
                let old = previous.0.get(target).map(|record| &record.result);
                if old != Some(&record.result) {
                    log::info!(event = "replica.readiness", service_id = target.service_id.as_str(), replica_id = target.replica_id.as_str(), version = target.version.as_str(), address:? = record.result.address, ready = !record.result.ready.is_empty(), reason = record.result.reason; "replica readiness changed");
                }
            }
        }
        observations.send_replace(Arc::new(Observations(next)));
        tokio::select! {
            () = stop.cancelled() => return,
            result = snapshots.changed() => if result.is_err() { return; },
            () = tokio::time::sleep(PROBE_INTERVAL) => {},
        }
    }
}
