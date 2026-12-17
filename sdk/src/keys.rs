//! The gateway's public signing keys as a verifier holds them, refetched from admin when
//! a connection hello names a generation newer than any the verifier knows.

use crate::admin::{AdminClient, Error, GatewayPublicKey};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::watch;

/// A generation a fetch did not find is not fetched again for this long.
const REFETCH_INTERVAL: Duration = Duration::from_secs(30);
/// Generations remembered as missing at most; the oldest is forgotten first.
const MAX_MISSES: usize = 64;

/// The public keys this verifier knows, fetched from admin for a generation newer than any
/// of them.
///
/// Only a hello whose generation is newer than the newest known key starts a fetch: a
/// rotation always adds a newer generation, so an older or retired one is never fetched.
/// One fetch runs at a time; hellos that arrive meanwhile wait for it and use what it
/// brought. A generation the fetch did not bring (a bogus one any peer can send) is
/// remembered for [`REFETCH_INTERVAL`] and not fetched again, without delaying a fetch for
/// another generation, such as a real rotation.
pub(crate) struct KeyRing {
    /// Replaced whole by the one fetching caller, read by every verification. Every change,
    /// and the end of every fetch, wakes the callers waiting for it.
    known: watch::Sender<Arc<Known>>,
    admin: AdminClient,
    /// Set by the one caller fetching. Acquired with compare-exchange and released by
    /// `Fetching::drop`, also when that caller is cancelled.
    fetching: AtomicBool,
    epoch: Instant,
}

/// The keys and the generations recently fetched in vain.
struct Known {
    keys: Arc<[VerifyingKey]>,
    /// `(generation, milliseconds since the ring's epoch when the fetch missed it)`.
    misses: Vec<(u32, u64)>,
}

/// What the known keys say about a generation.
enum Lookup {
    Found([u8; 32]),
    /// Not known, and not worth a fetch.
    Unknown,
    /// Newer than every known key, and not missed recently.
    Fetch,
}

impl Known {
    fn lookup(&self, generation: u32, now: u64) -> Lookup {
        if let Some(key) = self.keys.iter().find(|key| key.generation == generation) {
            return Lookup::Found(key.public_key);
        }
        let newest = self
            .keys
            .iter()
            .map(|key| key.generation)
            .max()
            .unwrap_or(0);
        let interval = millis(REFETCH_INTERVAL);
        let missed = self
            .misses
            .iter()
            .any(|&(missed, at)| missed == generation && now.saturating_sub(at) < interval);
        if generation <= newest || missed {
            Lookup::Unknown
        } else {
            Lookup::Fetch
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct VerifyingKey {
    generation: u32,
    public_key: [u8; 32],
}

/// Unix seconds by the system clock.
pub(crate) fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

/// Decodes published keys; every key must be an ed25519 key of 32 bytes.
pub(crate) fn parse_keys(keys: &[GatewayPublicKey]) -> Result<Arc<[VerifyingKey]>, Error> {
    keys.iter()
        .map(|key| {
            if key.algorithm != "ed25519" {
                return Err(Error::InvalidSigningKey(format!(
                    "generation {} uses unsupported algorithm {:?}",
                    key.generation, key.algorithm
                )));
            }
            if key.generation == 0 {
                return Err(Error::InvalidSigningKey("generation 0".into()));
            }
            let public_key = URL_SAFE_NO_PAD
                .decode(&key.public_key)
                .ok()
                .and_then(|bytes| <[u8; 32]>::try_from(bytes).ok())
                .ok_or_else(|| {
                    Error::InvalidSigningKey(format!(
                        "generation {} is not 32 bytes of base64url",
                        key.generation
                    ))
                })?;
            Ok(VerifyingKey {
                generation: key.generation,
                public_key,
            })
        })
        .collect()
}

impl KeyRing {
    pub(crate) fn new(admin: AdminClient, keys: Arc<[VerifyingKey]>) -> Self {
        Self {
            known: watch::Sender::new(Arc::new(Known {
                keys,
                misses: Vec::new(),
            })),
            admin,
            fetching: AtomicBool::new(false),
            epoch: Instant::now(),
        }
    }

    /// The key of `generation`, fetching the keys when it is newer than every known one.
    pub(crate) async fn key(&self, generation: u32) -> Option<[u8; 32]> {
        // Fetches by other callers waited for; a second one that did not bring the key
        // ends the wait.
        let mut waited = 0;
        loop {
            // Subscribed before looking, so a fetch that ends after the look wakes us.
            let mut changes = self.known.subscribe();
            match changes
                .borrow_and_update()
                .lookup(generation, self.millis())
            {
                Lookup::Found(key) => return Some(key),
                Lookup::Unknown => return None,
                // Two fetches that ended after this hello arrived did not bring it. (One
                // may have been answered just before a rotation.)
                Lookup::Fetch if waited >= 2 => return None,
                Lookup::Fetch => {}
            }
            if self
                .fetching
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                let fetching = Fetching(self);
                if changes.has_changed().unwrap_or(false) {
                    // Another fetch ended in between: look again first.
                    drop(fetching);
                    continue;
                }
                self.fetch(generation).await;
                drop(fetching);
                return match self.known.borrow().lookup(generation, self.millis()) {
                    Lookup::Found(key) => Some(key),
                    Lookup::Unknown | Lookup::Fetch => None,
                };
            }
            // Another caller is fetching: use what it brings.
            if changes.changed().await.is_err() {
                return None;
            }
            waited += 1;
        }
    }

    /// Fetches `GET /signing-keys` for `generation` and records it as missed when the
    /// answer does not have it.
    async fn fetch(&self, generation: u32) {
        let fetched = self
            .admin
            .signing_keys()
            .await
            .and_then(|keys| parse_keys(&keys));
        let now = self.millis();
        self.known.send_modify(|known| {
            let keys = match fetched {
                Ok(keys) => keys,
                Err(error) => {
                    log::warn!("could not refetch Vanguard's signing keys: {error}");
                    Arc::clone(&known.keys)
                }
            };
            let interval = millis(REFETCH_INTERVAL);
            let mut misses: Vec<(u32, u64)> = known
                .misses
                .iter()
                .copied()
                .filter(|&(_, at)| now.saturating_sub(at) < interval)
                .collect();
            if !keys.iter().any(|key| key.generation == generation) {
                if misses.len() >= MAX_MISSES {
                    misses.remove(0);
                }
                misses.push((generation, now));
            }
            *known = Arc::new(Known { keys, misses });
        });
    }

    fn millis(&self) -> u64 {
        u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX)
    }
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Releases the fetch flag and wakes the callers waiting for the fetch, also when the
/// fetching caller is cancelled.
struct Fetching<'a>(&'a KeyRing);

impl Drop for Fetching<'_> {
    fn drop(&mut self) {
        self.0.fetching.store(false, Ordering::Release);
        self.0.known.send_modify(|_| {});
    }
}
