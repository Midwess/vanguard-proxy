//! HTTPS listener and upstream TLS settings. Paths are read here; the proxy loads and
//! validates the PEM files so that a reload can check them again.

use std::{
    env::{self, VarError},
    io,
    net::SocketAddr,
    path::PathBuf,
};

/// A certificate chain and its private key, as PEM files.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CertificateFiles {
    pub chain: PathBuf,
    pub key: PathBuf,
}

/// The HTTPS proxy listener (Kong's `8443`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TlsListenerConfig {
    pub addr: SocketAddr,
    /// Served when no other certificate matches the client's SNI, or without SNI. Optional:
    /// without it, such clients fail the handshake, and the listener may serve only
    /// managed certificates from PostgreSQL.
    pub default_certificate: Option<CertificateFiles>,
    /// Selected by the DNS names in their subject alternative names.
    pub certificates: Vec<CertificateFiles>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TlsSettings {
    /// `None` unless `VANGUARD_TLS_ENABLED=true`.
    pub listener: Option<TlsListenerConfig>,
    /// Extra certificate authorities for verifying `https` and `grpcs` replicas.
    pub upstream_ca_bundle: Option<PathBuf>,
}

impl TlsSettings {
    /// Reads `VANGUARD_TLS_ENABLED`, `VANGUARD_TLS_ADDR`, `VANGUARD_TLS_CERT`,
    /// `VANGUARD_TLS_KEY`, `VANGUARD_TLS_SNI_CERTS`, and `VANGUARD_UPSTREAM_CA_BUNDLE`.
    pub fn from_env() -> io::Result<Self> {
        Self::from_lookup(|name| env::var(name))
    }

    pub fn from_lookup(lookup: impl Fn(&str) -> Result<String, VarError>) -> io::Result<Self> {
        let optional = |name: &str| match lookup(name) {
            Ok(value) => Ok(Some(value)),
            Err(VarError::NotPresent) => Ok(None),
            Err(error) => Err(invalid(format!("{name}: {error}"))),
        };
        let enabled = match optional("VANGUARD_TLS_ENABLED")?.as_deref() {
            None | Some("false") => false,
            Some("true") => true,
            Some(_) => return Err(invalid("VANGUARD_TLS_ENABLED must be true or false")),
        };
        let chain = optional("VANGUARD_TLS_CERT")?;
        let key = optional("VANGUARD_TLS_KEY")?;
        let sni = optional("VANGUARD_TLS_SNI_CERTS")?;
        let upstream_ca_bundle = optional("VANGUARD_UPSTREAM_CA_BUNDLE")?.map(PathBuf::from);
        if !enabled {
            if chain.is_some() || key.is_some() || sni.is_some() {
                return Err(invalid(
                    "certificates are configured but VANGUARD_TLS_ENABLED is not true",
                ));
            }
            return Ok(Self {
                listener: None,
                upstream_ca_bundle,
            });
        }
        let default_certificate = match (chain, key) {
            (Some(chain), Some(key)) => Some(CertificateFiles {
                chain: chain.into(),
                key: key.into(),
            }),
            (None, None) => None,
            (Some(_), None) => {
                return Err(invalid("VANGUARD_TLS_CERT is set without VANGUARD_TLS_KEY"));
            }
            (None, Some(_)) => {
                return Err(invalid("VANGUARD_TLS_KEY is set without VANGUARD_TLS_CERT"));
            }
        };
        let addr = match optional("VANGUARD_TLS_ADDR")? {
            Some(value) => value
                .parse()
                .map_err(|_| invalid("VANGUARD_TLS_ADDR must be an IP address and port"))?,
            None => SocketAddr::from(([127, 0, 0, 1], 8443)),
        };
        let certificates = sni
            .as_deref()
            .map(certificate_pairs)
            .transpose()?
            .unwrap_or_default();
        Ok(Self {
            listener: Some(TlsListenerConfig {
                addr,
                default_certificate,
                certificates,
            }),
            upstream_ca_bundle,
        })
    }
}

/// `chain=key` pairs separated by commas.
fn certificate_pairs(list: &str) -> io::Result<Vec<CertificateFiles>> {
    list.split(',')
        .map(str::trim)
        .filter(|pair| !pair.is_empty())
        .map(|pair| match pair.split_once('=') {
            Some((chain, key)) if !chain.trim().is_empty() && !key.trim().is_empty() => {
                Ok(CertificateFiles {
                    chain: chain.trim().into(),
                    key: key.trim().into(),
                })
            }
            _ => Err(invalid(
                "VANGUARD_TLS_SNI_CERTS must list chain=key pairs separated by commas",
            )),
        })
        .collect()
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn read(vars: &[(&str, &str)]) -> io::Result<TlsSettings> {
        let vars: HashMap<String, String> = vars
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect();
        TlsSettings::from_lookup(|name| vars.get(name).cloned().ok_or(VarError::NotPresent))
    }

    fn files(chain: &str, key: &str) -> CertificateFiles {
        CertificateFiles {
            chain: chain.into(),
            key: key.into(),
        }
    }

    #[test]
    fn https_is_off_unless_enabled() {
        let settings = read(&[]).unwrap();
        assert_eq!(settings.listener, None);
        assert_eq!(settings.upstream_ca_bundle, None);
    }

    #[test]
    fn the_default_certificate_is_optional_but_complete() {
        // Managed certificates from PostgreSQL may be the only certificates.
        let settings = read(&[("VANGUARD_TLS_ENABLED", "true")]).unwrap();
        assert_eq!(settings.listener.unwrap().default_certificate, None);
        let error = read(&[
            ("VANGUARD_TLS_ENABLED", "true"),
            ("VANGUARD_TLS_CERT", "/certs/default/tls.crt"),
        ])
        .unwrap_err();
        assert!(error.to_string().contains("VANGUARD_TLS_KEY"), "{error}");
    }

    #[test]
    fn reads_the_listener_and_its_certificates() {
        let settings = read(&[
            ("VANGUARD_TLS_ENABLED", "true"),
            ("VANGUARD_TLS_CERT", "/certs/default/tls.crt"),
            ("VANGUARD_TLS_KEY", "/certs/default/tls.key"),
            (
                "VANGUARD_TLS_SNI_CERTS",
                "/certs/orders/tls.crt=/certs/orders/tls.key, /certs/wild/tls.crt=/certs/wild/tls.key",
            ),
            ("VANGUARD_UPSTREAM_CA_BUNDLE", "/certs/internal-ca.pem"),
        ])
        .unwrap();
        let listener = settings.listener.unwrap();
        assert_eq!(listener.addr, SocketAddr::from(([127, 0, 0, 1], 8443)));
        assert_eq!(
            listener.default_certificate,
            Some(files("/certs/default/tls.crt", "/certs/default/tls.key"))
        );
        assert_eq!(
            listener.certificates,
            [
                files("/certs/orders/tls.crt", "/certs/orders/tls.key"),
                files("/certs/wild/tls.crt", "/certs/wild/tls.key"),
            ]
        );
        assert_eq!(
            settings.upstream_ca_bundle,
            Some(PathBuf::from("/certs/internal-ca.pem"))
        );
    }

    #[test]
    fn the_bind_address_can_be_overridden() {
        let settings = read(&[
            ("VANGUARD_TLS_ENABLED", "true"),
            ("VANGUARD_TLS_ADDR", "0.0.0.0:443"),
            ("VANGUARD_TLS_CERT", "a.crt"),
            ("VANGUARD_TLS_KEY", "a.key"),
        ])
        .unwrap();
        assert_eq!(
            settings.listener.unwrap().addr,
            SocketAddr::from(([0, 0, 0, 0], 443))
        );
    }

    #[test]
    fn rejects_malformed_settings() {
        for vars in [
            vec![("VANGUARD_TLS_ENABLED", "yes")],
            vec![
                ("VANGUARD_TLS_ENABLED", "true"),
                ("VANGUARD_TLS_ADDR", "8443"),
                ("VANGUARD_TLS_CERT", "a.crt"),
                ("VANGUARD_TLS_KEY", "a.key"),
            ],
            vec![
                ("VANGUARD_TLS_ENABLED", "true"),
                ("VANGUARD_TLS_CERT", "a.crt"),
                ("VANGUARD_TLS_KEY", "a.key"),
                ("VANGUARD_TLS_SNI_CERTS", "only-a-chain.crt"),
            ],
            // Certificates without the listener enabled are a configuration mistake.
            vec![
                ("VANGUARD_TLS_CERT", "a.crt"),
                ("VANGUARD_TLS_KEY", "a.key"),
            ],
        ] {
            assert!(read(&vars).is_err(), "{vars:?} was accepted");
        }
    }
}
