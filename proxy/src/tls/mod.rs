//! TLS for the HTTPS listener.

mod certificates;

pub use certificates::CertificateStore;
use rustls::crypto::CryptoProvider;
use std::sync::Arc;

/// The `ring` provider, chosen for a smaller build and footprint than `aws-lc-rs`
/// (design Decision 10). rustls 0.23.48 deprecates it because `ring` offers no
/// post-quantum key exchange; switching providers is the way to get one.
#[allow(deprecated)]
pub fn provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

#[cfg(test)]
mod tests;
