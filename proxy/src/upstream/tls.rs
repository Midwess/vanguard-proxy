//! TLS to `https` and `grpcs` replicas. Certificates are verified against the public
//! roots plus an optional CA bundle; the client configuration is built on the first TLS
//! connection, so gateways without TLS replicas never load the roots.

use super::pool::Protocol;
use rustls::{
    ClientConfig, RootCertStore,
    pki_types::{CertificateDer, pem::PemObject},
    version,
};
use std::{
    fmt, io,
    path::Path,
    sync::{Arc, OnceLock},
};
use tokio_rustls::TlsConnector;

#[derive(Default)]
pub struct UpstreamTls {
    /// Extra authorities from `VANGUARD_UPSTREAM_CA_BUNDLE`, validated at startup.
    extra_roots: Vec<CertificateDer<'static>>,
    connectors: OnceLock<Connectors>,
}

struct Connectors {
    http1: TlsConnector,
    h2: TlsConnector,
}

impl UpstreamTls {
    /// Reads and validates the CA bundle, if any; errors name the file.
    pub fn new(ca_bundle: Option<&Path>) -> io::Result<Self> {
        let Some(path) = ca_bundle else {
            return Ok(Self::default());
        };
        let invalid = |problem: &dyn fmt::Display| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{}: {problem}", path.display()),
            )
        };
        let extra_roots = CertificateDer::pem_file_iter(path)
            .and_then(Iterator::collect::<Result<Vec<_>, _>>)
            .map_err(|error| invalid(&error))?;
        if extra_roots.is_empty() {
            return Err(invalid(&"no certificate in the CA bundle"));
        }
        for root in &extra_roots {
            webpki::anchor_from_trusted_cert(root).map_err(|error| invalid(&error))?;
        }
        Ok(Self {
            extra_roots,
            connectors: OnceLock::new(),
        })
    }

    /// A connector offering the ALPN protocol that `protocol` speaks.
    pub fn connector(&self, protocol: Protocol) -> &TlsConnector {
        let connectors = self.connectors.get_or_init(|| {
            let mut roots = RootCertStore {
                roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
            };
            // Validated in `new`.
            let (_, rejected) = roots.add_parsable_certificates(self.extra_roots.iter().cloned());
            debug_assert_eq!(rejected, 0);
            let config = |alpn: &[u8]| {
                let mut config = ClientConfig::builder_with_provider(crate::tls::provider())
                    .with_protocol_versions(&[&version::TLS13, &version::TLS12])
                    .expect("the provider supports TLS 1.2 and 1.3")
                    .with_root_certificates(roots.clone())
                    .with_no_client_auth();
                config.alpn_protocols = vec![alpn.to_vec()];
                TlsConnector::from(Arc::new(config))
            };
            Connectors {
                http1: config(b"http/1.1"),
                h2: config(b"h2"),
            }
        });
        match protocol {
            Protocol::Http1 => &connectors.http1,
            Protocol::H2 => &connectors.h2,
        }
    }
}
