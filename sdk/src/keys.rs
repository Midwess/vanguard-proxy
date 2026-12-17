//! The gateway's public signing keys as a verifier holds them, refetched from admin when
//! a connection hello names a generation the verifier does not know.

use crate::admin::{AdminClient, Error, GatewayPublicKey};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::watch;

/// At most one key refetch per verifier in this interval.
const REFETCH_INTERVAL: Duration = Duration::from_secs(30);

/// The public keys this verifier knows, refetched from admin for an unknown generation.
pub(crate) struct KeyRing {
    /// Replaced whole by the one refetching caller, read by every verification.
    keys: watch::Sender<Arc<[VerifyingKey]>>,
    admin: AdminClient,
    /// Set by the one caller refetching. Acquired with compare-exchange and released by
    /// `Refetching::drop`, also when that caller is cancelled.
    refetching: AtomicBool,
    /// Milliseconds since `epoch` before which no refetch starts. An independent value:
    /// `Relaxed`.
    next_refetch: AtomicU64,
    epoch: Instant,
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
            keys: watch::Sender::new(keys),
            admin,
            refetching: AtomicBool::new(false),
            next_refetch: AtomicU64::new(0),
            epoch: Instant::now(),
        }
    }

    fn find(&self, generation: u32) -> Option<[u8; 32]> {
        self.keys
            .borrow()
            .iter()
            .find(|key| key.generation == generation)
            .map(|key| key.public_key)
    }

    /// The key of `generation`, refetching the keys once if it is unknown.
    pub(crate) async fn key(&self, generation: u32) -> Option<[u8; 32]> {
        if let Some(key) = self.find(generation) {
            return Some(key);
        }
        self.refetch().await;
        self.find(generation)
    }

    /// Fetches `GET /signing-keys` unless another caller is, or one did within
    /// [`REFETCH_INTERVAL`]. Callers that do not fetch return at once.
    async fn refetch(&self) {
        let due = |now: u64| now >= self.next_refetch.load(Ordering::Relaxed);
        if !due(self.millis()) {
            return;
        }
        if self
            .refetching
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
        let _refetching = Refetching(&self.refetching);
        // Another caller may have finished a refetch between the check and the exchange.
        let now = self.millis();
        if !due(now) {
            return;
        }
        let interval = u64::try_from(REFETCH_INTERVAL.as_millis()).unwrap_or(u64::MAX);
        self.next_refetch
            .store(now.saturating_add(interval), Ordering::Relaxed);
        match self
            .admin
            .signing_keys()
            .await
            .and_then(|keys| parse_keys(&keys))
        {
            Ok(keys) => {
                self.keys.send_replace(keys);
            }
            Err(error) => {
                log::warn!("could not refetch Vanguard's signing keys: {error}");
            }
        }
    }

    fn millis(&self) -> u64 {
        u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX)
    }
}

/// Releases the refetch flag, also when the refetching caller is cancelled.
struct Refetching<'a>(&'a AtomicBool);

impl Drop for Refetching<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}
