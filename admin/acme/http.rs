//! The HTTPS client for the ACME directory and the Cloudflare API: rustls with ring and
//! the bundled web PKI roots (as the proxy uses for replicas), plus optional extra roots
//! such as Pebble's test CA. It does not depend on the operating system's trust store.

use bytes::Bytes;
use hyper::Request;
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::TokioExecutor,
};
use instant_acme::{BodyWrapper, BytesResponse, HttpClient};
use rustls::{
    ClientConfig, RootCertStore,
    pki_types::{CertificateDer, pem::PemObject},
};
use std::{io, path::Path, pin::Pin, sync::Arc};

pub type Connector = HttpsConnector<HttpConnector>;

/// A connector trusting the web PKI and the certificates in `extra_roots`. It also speaks
/// plain HTTP, which only local test servers use.
pub fn connector(extra_roots: Option<&Path>) -> io::Result<Connector> {
    let mut roots = RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    if let Some(path) = extra_roots {
        let invalid = |problem: &str| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{}: {problem}", path.display()),
            )
        };
        let certificates = CertificateDer::pem_file_iter(path)
            .map_err(|_| invalid("unreadable certificate bundle"))?;
        for certificate in certificates {
            let certificate = certificate.map_err(|_| invalid("unreadable certificate"))?;
            roots
                .add(certificate)
                .map_err(|_| invalid("unusable root certificate"))?;
        }
    }
    let config = ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .map_err(io::Error::other)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(HttpsConnectorBuilder::new()
        .with_tls_config(config)
        .https_or_http()
        .enable_http1()
        .build())
}

/// ring, like the proxy's TLS (`proxy/src/tls`); rustls deprecates its default provider
/// only for lacking post-quantum key exchange.
#[allow(deprecated)]
fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

/// The ACME client's transport.
pub(super) struct AcmeHttp(Client<Connector, BodyWrapper<Bytes>>);

impl AcmeHttp {
    pub(super) fn new(connector: Connector) -> Self {
        Self(Client::builder(TokioExecutor::new()).build(connector))
    }
}

impl HttpClient for AcmeHttp {
    fn request(
        &self,
        request: Request<BodyWrapper<Bytes>>,
    ) -> Pin<Box<dyn Future<Output = Result<BytesResponse, instant_acme::Error>> + Send>> {
        let response = self.0.request(request);
        Box::pin(async move {
            response
                .await
                .map(BytesResponse::from)
                .map_err(|error| instant_acme::Error::Other(Box::new(error)))
        })
    }
}
