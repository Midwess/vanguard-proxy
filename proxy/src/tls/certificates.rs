//! Certificates for the HTTPS listener, selected by the client's SNI: an exact name, then
//! a single-label wildcard, then the default certificate.

use rustls::{
    crypto::CryptoProvider,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    server::{ClientHello, ResolvesServerCert},
    sign::CertifiedKey,
};
use std::{collections::HashMap, fmt, io, path::Path, sync::Arc};
use vanguard_config::{CertificateFiles, TlsListenerConfig};

/// A validated certificate set. Immutable: a reload builds a new store.
pub struct CertificateStore {
    default: Arc<CertifiedKey>,
    /// Lowercase DNS names from subject alternative names.
    exact: HashMap<Box<str>, Arc<CertifiedKey>>,
    /// `*.example.com` stored as `example.com`.
    wildcard: HashMap<Box<str>, Arc<CertifiedKey>>,
}

impl CertificateStore {
    /// Loads and checks every certificate: chains parse, keys load and match their
    /// certificates, and no DNS name belongs to two certificates. Errors name files,
    /// never key material.
    pub fn load(config: &TlsListenerConfig) -> io::Result<Self> {
        let provider = super::provider();
        let default = Arc::new(load_certified(&provider, &config.default_certificate)?);
        let mut store = Self {
            default: Arc::clone(&default),
            exact: HashMap::new(),
            wildcard: HashMap::new(),
        };
        store.index(&default, &config.default_certificate)?;
        for files in &config.certificates {
            let certified = Arc::new(load_certified(&provider, files)?);
            store.index(&certified, files)?;
        }
        Ok(store)
    }

    /// The certificate for a client's SNI name; the default without one.
    pub fn select(&self, server_name: Option<&str>) -> &Arc<CertifiedKey> {
        let Some(name) = server_name else {
            return &self.default;
        };
        let name = name.trim_end_matches('.').to_ascii_lowercase();
        if let Some(certified) = self.exact.get(name.as_str()) {
            return certified;
        }
        name.split_once('.')
            .and_then(|(_, parent)| self.wildcard.get(parent))
            .unwrap_or(&self.default)
    }

    fn index(&mut self, certified: &Arc<CertifiedKey>, files: &CertificateFiles) -> io::Result<()> {
        let leaf = webpki::EndEntityCert::try_from(&certified.cert[0])
            .map_err(|error| invalid(&files.chain, format!("unreadable certificate: {error}")))?;
        for name in leaf.valid_dns_names() {
            let name = name.trim_end_matches('.').to_ascii_lowercase();
            let (names, key) = match name.strip_prefix("*.") {
                Some(parent) => (&mut self.wildcard, parent.to_owned()),
                None => (&mut self.exact, name.clone()),
            };
            if names.insert(key.into(), Arc::clone(certified)).is_some() {
                return Err(invalid(
                    &files.chain,
                    format!("{name} is already served by another certificate"),
                ));
            }
        }
        Ok(())
    }
}

impl ResolvesServerCert for CertificateStore {
    fn resolve(&self, client_hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(Arc::clone(self.select(client_hello.server_name())))
    }
}

impl fmt::Debug for CertificateStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CertificateStore")
            .field("exact", &self.exact.len())
            .field("wildcard", &self.wildcard.len())
            .finish_non_exhaustive()
    }
}

fn load_certified(provider: &CryptoProvider, files: &CertificateFiles) -> io::Result<CertifiedKey> {
    let chain = CertificateDer::pem_file_iter(&files.chain)
        .and_then(Iterator::collect::<Result<Vec<_>, _>>)
        .map_err(|error| {
            invalid(
                &files.chain,
                format!("unreadable certificate chain: {error}"),
            )
        })?;
    if chain.is_empty() {
        return Err(invalid(&files.chain, "no certificate in the file"));
    }
    // The key's own error text could quote the file; report only that it failed.
    let key = PrivateKeyDer::from_pem_file(&files.key)
        .map_err(|_| invalid(&files.key, "no readable private key in the file"))?;
    let signing = provider
        .key_provider
        .load_private_key(key)
        .map_err(|_| invalid(&files.key, "unsupported private key"))?;
    let certified = CertifiedKey::new(chain, signing);
    certified
        .keys_match()
        .map_err(|_| invalid(&files.key, "the key does not match the certificate"))?;
    // Reject chains whose leaf is not a usable end-entity certificate.
    webpki::EndEntityCert::try_from(&certified.cert[0])
        .map_err(|error| invalid(&files.chain, format!("unreadable certificate: {error}")))?;
    Ok(certified)
}

fn invalid(path: &Path, problem: impl fmt::Display) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("{}: {problem}", path.display()),
    )
}
