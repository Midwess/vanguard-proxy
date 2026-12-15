//! A tonic [`Channel`] over the proxy instances of the best region tier.
//!
//! Each call to [`GatewayChannel::channel`] refreshes the directory when due and applies
//! membership changes to the channel, which balances requests over the instances it
//! inserted. tonic sends only on endpoints that are connected, so an instance that refuses
//! connections never receives a request; it leaves the channel when its lease expires. A
//! stream the proxy refuses (`REFUSED_STREAM`, beyond its 32 concurrent streams) surfaces
//! as `UNAVAILABLE`, which callers may retry.

use crate::directory::{DiscoveryError, ProxyDirectory};
use std::{collections::HashSet, time::Duration};
use tokio::sync::{mpsc::Sender, watch};
use tonic::transport::{Channel, Endpoint, channel::Change};

/// How many membership changes may wait for the channel to apply them.
const PENDING_CHANGES: usize = 256;

pub struct GatewayChannel {
    directory: ProxyDirectory,
    channel: Channel,
    changes: Sender<Change<String, Endpoint>>,
    /// Keys inserted into the channel. Updated under the watch lock, so concurrent calls
    /// apply each change once.
    inserted: watch::Sender<HashSet<String>>,
}

impl GatewayChannel {
    /// Must be called inside a Tokio runtime: the channel runs a background balancer.
    pub fn new(directory: ProxyDirectory) -> Self {
        let (channel, changes) = Channel::balance_channel(PENDING_CHANGES);
        let (inserted, _) = watch::channel(HashSet::new());
        Self {
            directory,
            channel,
            changes,
            inserted,
        }
    }

    /// The channel, with membership brought up to date with the directory.
    pub async fn channel(&self) -> Result<Channel, DiscoveryError> {
        let targets = self.directory.best_tier().await;
        if targets.is_empty() {
            return Err(DiscoveryError::NoInstance);
        }
        let connect_timeout: Duration = self.directory.options().connect_timeout;
        let mut endpoints = Vec::with_capacity(targets.len());
        for target in targets {
            let key = target.id.unwrap_or_else(|| target.authority.clone());
            let endpoint = Endpoint::from_shared(format!("http://{}", target.authority))
                .map_err(|error| DiscoveryError::InvalidRequest(error.to_string()))?
                .connect_timeout(connect_timeout)
                .tcp_nodelay(true);
            endpoints.push((key, endpoint));
        }
        self.inserted.send_if_modified(|inserted| {
            let wanted: HashSet<&String> = endpoints.iter().map(|(key, _)| key).collect();
            let mut changed = false;
            let gone: Vec<String> = inserted
                .iter()
                .filter(|key| !wanted.contains(key))
                .cloned()
                .collect();
            for key in gone {
                if self.changes.try_send(Change::Remove(key.clone())).is_ok() {
                    inserted.remove(&key);
                    changed = true;
                }
            }
            for (key, endpoint) in &endpoints {
                if !inserted.contains(key)
                    && self
                        .changes
                        .try_send(Change::Insert(key.clone(), endpoint.clone()))
                        .is_ok()
                {
                    inserted.insert(key.clone());
                    changed = true;
                }
            }
            changed
        });
        Ok(self.channel.clone())
    }
}
