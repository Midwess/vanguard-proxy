//! Certificates for the HTTPS listener, selected by the client's SNI: an exact name, then
//! a single-label wildcard, then the default certificate when one is configured.
//!
//! Certificates come from the configured files and from the managed certificates the admin
//! stores in PostgreSQL. A file certificate keeps every name it covers. An invalid file
//! fails the whole set; an invalid managed certificate is skipped and logged, so one bad
//! row cannot take the listener down.

use rustls::{
    crypto::CryptoProvider,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    server::{ClientHello, ResolvesServerCert},
    sign::CertifiedKey,
};
use std::{collections::HashMap, fmt, io, path::Path, sync::Arc};
use vanguard_config::{CertificateFiles, TlsListenerConfig};

/// A certificate the admin issued, as stored in `tls_certificates`.
#[derive(Clone, PartialEq, Eq)]
pub struct ManagedCertificate {
    pub domain: String,
    pub chain_pem: String,
    pub key_pem: String,
}

impl fmt::Debug for ManagedCertificate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ManagedCertificate")
            .field("domain", &self.domain)
            .finish_non_exhaustive()
    }
}

/// A validated certificate set. Immutable: a reload builds a new store.
pub struct CertificateStore {
    default: Option<Arc<CertifiedKey>>,
    /// Lowercase DNS names from subject alternative names.
    exact: HashMap<Box<str>, Arc<CertifiedKey>>,
    /// `*.example.com` stored as `example.com`.
    wildcard: HashMap<Box<str>, Arc<CertifiedKey>>,
}

impl CertificateStore {
    /// The configured files only.
    pub fn load(config: &TlsListenerConfig) -> io::Result<Self> {
        Self::build(config, &[])
    }

    /// Loads and checks every file certificate: chains parse, keys load and match their
    /// certificates, and no DNS name belongs to two files. Then adds each usable managed
    /// certificate for the names no file covers. Errors name files, never key material.
    pub fn build(config: &TlsListenerConfig, managed: &[ManagedCertificate]) -> io::Result<Self> {
        let provider = super::provider();
        let mut store = Self {
            default: None,
            exact: HashMap::new(),
            wildcard: HashMap::new(),
        };
        if let Some(files) = &config.default_certificate {
            let default = Arc::new(load_files(&provider, files)?);
            store.index_file(&default, files)?;
            store.default = Some(default);
        }
        for files in &config.certificates {
            let certified = Arc::new(load_files(&provider, files)?);
            store.index_file(&certified, files)?;
        }
        for certificate in managed {
            store.add_managed(&provider, certificate);
        }
        Ok(store)
    }

    /// The certificate for a client's SNI name; the default without one or without a
    /// match, and `None` when there is no default either.
    pub fn select(&self, server_name: Option<&str>) -> Option<&Arc<CertifiedKey>> {
        let Some(name) = server_name else {
            return self.default.as_ref();
        };
        let name = name.trim_end_matches('.').to_ascii_lowercase();
        if let Some(certified) = self.exact.get(name.as_str()) {
            return Some(certified);
        }
        name.split_once('.')
            .and_then(|(_, parent)| self.wildcard.get(parent))
            .or(self.default.as_ref())
    }

    /// How many certificates serve names, the default included.
    pub fn len(&self) -> usize {
        let mut seen: Vec<*const CertifiedKey> = Vec::new();
        for certified in self
            .exact
            .values()
            .chain(self.wildcard.values())
            .chain(&self.default)
        {
            let pointer = Arc::as_ptr(certified);
            if !seen.contains(&pointer) {
                seen.push(pointer);
            }
        }
        seen.len()
    }

    fn index_file(
        &mut self,
        certified: &Arc<CertifiedKey>,
        files: &CertificateFiles,
    ) -> io::Result<()> {
        let names = dns_names(certified)
            .map_err(|error| invalid(&files.chain, format!("unreadable certificate: {error}")))?;
        for name in names {
            let (names, key) = self.slot(&name);
            if names.insert(key.into(), Arc::clone(certified)).is_some() {
                return Err(invalid(
                    &files.chain,
                    format!("{name} is already served by another certificate"),
                ));
            }
        }
        Ok(())
    }

    fn add_managed(&mut self, provider: &CryptoProvider, certificate: &ManagedCertificate) {
        let domain = certificate.domain.as_str();
        let certified = match load_pem(provider, &certificate.chain_pem, &certificate.key_pem) {
            Ok(certified) => Arc::new(certified),
            Err(problem) => {
                log::error!(event = "tls.managed_certificate_rejected", domain = domain, problem = problem; "a managed certificate is unusable and is not served");
                return;
            }
        };
        let Ok(names) = dns_names(&certified) else {
            log::error!(event = "tls.managed_certificate_rejected", domain = domain, problem = "unreadable certificate"; "a managed certificate is unusable and is not served");
            return;
        };
        for name in names {
            let (names, key) = self.slot(&name);
            if names.contains_key(key.as_str()) {
                log::warn!(event = "tls.managed_certificate_overlap", domain = domain, name = name.as_str(); "a configured certificate already serves this name");
                continue;
            }
            names.insert(key.into(), Arc::clone(&certified));
        }
    }

    /// The map and key for a DNS name: wildcards by their parent name.
    fn slot(&mut self, name: &str) -> (&mut HashMap<Box<str>, Arc<CertifiedKey>>, String) {
        match name.strip_prefix("*.") {
            Some(parent) => (&mut self.wildcard, parent.to_owned()),
            None => (&mut self.exact, name.to_owned()),
        }
    }
}

impl ResolvesServerCert for CertificateStore {
    fn resolve(&self, client_hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        self.select(client_hello.server_name()).cloned()
    }
}

impl fmt::Debug for CertificateStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CertificateStore")
            .field("default", &self.default.is_some())
            .field("exact", &self.exact.len())
            .field("wildcard", &self.wildcard.len())
            .finish_non_exhaustive()
    }
}

/// Lowercase DNS names of the leaf certificate.
fn dns_names(certified: &CertifiedKey) -> Result<Vec<String>, webpki::Error> {
    let leaf = webpki::EndEntityCert::try_from(&certified.cert[0])?;
    Ok(leaf
        .valid_dns_names()
        .map(|name| name.trim_end_matches('.').to_ascii_lowercase())
        .collect())
}

fn load_files(provider: &CryptoProvider, files: &CertificateFiles) -> io::Result<CertifiedKey> {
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
    certified(provider, chain, key).map_err(|problem| {
        let path = if problem.contains("key") {
            &files.key
        } else {
            &files.chain
        };
        invalid(path, problem)
    })
}

fn load_pem(
    provider: &CryptoProvider,
    chain_pem: &str,
    key_pem: &str,
) -> Result<CertifiedKey, &'static str> {
    let chain = CertificateDer::pem_slice_iter(chain_pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| "unreadable certificate chain")?;
    if chain.is_empty() {
        return Err("no certificate in the chain");
    }
    let key =
        PrivateKeyDer::from_pem_slice(key_pem.as_bytes()).map_err(|_| "unreadable private key")?;
    certified(provider, chain, key)
}

fn certified(
    provider: &CryptoProvider,
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
) -> Result<CertifiedKey, &'static str> {
    let signing = provider
        .key_provider
        .load_private_key(key)
        .map_err(|_| "unsupported private key")?;
    let certified = CertifiedKey::new(chain, signing);
    certified
        .keys_match()
        .map_err(|_| "the key does not match the certificate")?;
    // Reject chains whose leaf is not a usable end-entity certificate.
    webpki::EndEntityCert::try_from(&certified.cert[0]).map_err(|_| "unreadable certificate")?;
    Ok(certified)
}

fn invalid(path: &Path, problem: impl fmt::Display) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("{}: {problem}", path.display()),
    )
}
