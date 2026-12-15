//! TLS for the HTTPS listener.

mod certificates;
pub(crate) mod reload;

pub use certificates::{CertificateStore, ManagedCertificate};
pub use reload::{ReloadTriggers, follow as follow_reloads};
use rustls::{ServerConfig, crypto::CryptoProvider, version};
use std::{io, sync::Arc};

/// The listener's TLS settings: TLS 1.2 and 1.3, ALPN `h2` then `http/1.1`, and
/// certificates chosen by SNI from `store`.
pub fn server_config(store: Arc<CertificateStore>) -> io::Result<Arc<ServerConfig>> {
    let mut config = ServerConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&version::TLS13, &version::TLS12])
        .map_err(io::Error::other)?
        .with_no_client_auth()
        .with_cert_resolver(store);
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(Arc::new(config))
}

/// The `ring` provider, chosen for a smaller build and footprint than `aws-lc-rs`
/// (design Decision 10). rustls 0.23.48 deprecates it because `ring` offers no
/// post-quantum key exchange; switching providers is the way to get one.
///
/// Key exchange offers X25519 and P-256 only. rustls 0.23.49 servers rank P-384 above
/// both, so a client that lists P-384 but sends an X25519 key share, as OpenSSL and
/// browsers do, would get a HelloRetryRequest and a P-384 exchange, which `ring`
/// computes with generic bignum code. Without P-384 the client's own order decides.
/// Measured in `research/measurements/2026-12-15-tls.md`.
#[allow(deprecated)]
pub fn provider() -> Arc<CryptoProvider> {
    use rustls::crypto::ring::{default_provider, kx_group};
    Arc::new(CryptoProvider {
        kx_groups: vec![kx_group::X25519, kx_group::SECP256R1],
        ..default_provider()
    })
}

#[cfg(test)]
mod listener_tests;
#[cfg(test)]
mod managed_tests;
#[cfg(test)]
pub(crate) mod testing;
#[cfg(test)]
mod tests;
