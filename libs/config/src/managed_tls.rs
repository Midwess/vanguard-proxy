use std::{env, fmt, io, path::PathBuf};

/// Let's Encrypt's production ACME directory.
pub const LETS_ENCRYPT: &str = "https://acme-v02.api.letsencrypt.org/directory";

/// Certificates the admin issues and renews for the domains in `VANGUARD_TLS_DOMAINS`.
/// Present only when that variable lists at least one domain.
#[derive(Clone, PartialEq, Eq)]
pub struct ManagedTlsConfig {
    /// Lowercase DNS names; each certificate also covers `*.<domain>`.
    pub domains: Vec<String>,
    /// `CLOUDFLARE_API_TOKEN`, or gate-man's `CLOUD_FLARE_API_TOKEN`.
    pub cloudflare_token: String,
    /// `VANGUARD_ACME_EMAIL`: the ACME account's contact.
    pub email: Option<String>,
    /// `VANGUARD_ACME_DIRECTORY`: Let's Encrypt production unless set.
    pub directory: String,
    /// `VANGUARD_ACME_CA_BUNDLE`: extra roots for the ACME directory, such as Pebble's.
    pub ca_bundle: Option<PathBuf>,
}

impl fmt::Debug for ManagedTlsConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ManagedTlsConfig")
            .field("domains", &self.domains)
            .field("cloudflare_token", &"<redacted>")
            .field("email", &self.email)
            .field("directory", &self.directory)
            .field("ca_bundle", &self.ca_bundle)
            .finish()
    }
}

impl ManagedTlsConfig {
    pub fn from_env() -> io::Result<Option<Self>> {
        Self::from_lookup(|name| env::var(name).ok())
    }

    /// Reads the settings through `lookup`; empty values count as unset.
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> io::Result<Option<Self>> {
        let value = |name: &str| {
            lookup(name)
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
        };
        let Some(listed) = value("VANGUARD_TLS_DOMAINS") else {
            return Ok(None);
        };
        let mut domains = Vec::new();
        for entry in listed
            .split(|c: char| c == ';' || c == ',' || c.is_whitespace())
            .filter(|entry| !entry.is_empty())
        {
            let domain = entry.trim_end_matches('.').to_ascii_lowercase();
            if !valid_domain(&domain) {
                return Err(invalid(format!(
                    "VANGUARD_TLS_DOMAINS: {entry:?} is not a domain name (list domains without \"*.\")"
                )));
            }
            if !domains.contains(&domain) {
                domains.push(domain);
            }
        }
        if domains.is_empty() {
            return Ok(None);
        }
        let cloudflare_token = value("CLOUDFLARE_API_TOKEN")
            .or_else(|| value("CLOUD_FLARE_API_TOKEN"))
            .ok_or_else(|| {
                invalid(
                    "VANGUARD_TLS_DOMAINS is set, so CLOUDFLARE_API_TOKEN (or CLOUD_FLARE_API_TOKEN) is required"
                        .to_owned(),
                )
            })?;
        Ok(Some(Self {
            domains,
            cloudflare_token,
            email: value("VANGUARD_ACME_EMAIL"),
            directory: value("VANGUARD_ACME_DIRECTORY").unwrap_or_else(|| LETS_ENCRYPT.to_owned()),
            ca_bundle: value("VANGUARD_ACME_CA_BUNDLE").map(PathBuf::from),
        }))
    }
}

/// At least two labels of letters, digits, and inner hyphens, within DNS length limits.
fn valid_domain(domain: &str) -> bool {
    let labels: Vec<&str> = domain.split('.').collect();
    domain.len() <= 253
        && labels.len() >= 2
        && labels.iter().all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        })
}

fn invalid(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn read(pairs: &[(&str, &str)]) -> io::Result<Option<ManagedTlsConfig>> {
        let vars: HashMap<String, String> = pairs
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect();
        ManagedTlsConfig::from_lookup(|name| vars.get(name).cloned())
    }

    #[test]
    fn the_feature_is_off_without_domains() {
        assert_eq!(read(&[]).unwrap(), None);
        assert_eq!(read(&[("VANGUARD_TLS_DOMAINS", " ; ,")]).unwrap(), None);
        // A token alone does not turn it on.
        assert_eq!(read(&[("CLOUDFLARE_API_TOKEN", "t")]).unwrap(), None);
    }

    #[test]
    fn domains_parse_like_gate_man_and_with_other_separators() {
        let config = read(&[
            (
                "VANGUARD_TLS_DOMAINS",
                "Example.com; api.example.com,midwess.com. example.com",
            ),
            ("CLOUDFLARE_API_TOKEN", "token"),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(
            config.domains,
            ["example.com", "api.example.com", "midwess.com"]
        );
        assert_eq!(config.directory, LETS_ENCRYPT);
        assert_eq!(config.email, None);
        assert_eq!(config.ca_bundle, None);
    }

    #[test]
    fn domains_without_a_token_refuse_to_start() {
        let error = read(&[("VANGUARD_TLS_DOMAINS", "example.com")]).unwrap_err();
        assert!(
            error.to_string().contains("CLOUDFLARE_API_TOKEN"),
            "{error}"
        );
        let gate_man = read(&[
            ("VANGUARD_TLS_DOMAINS", "example.com"),
            ("CLOUD_FLARE_API_TOKEN", "legacy"),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(gate_man.cloudflare_token, "legacy");
    }

    #[test]
    fn wildcards_and_malformed_names_are_rejected() {
        for bad in [
            "*.example.com",
            "localhost",
            "-bad.example.com",
            "a..b.com",
            "under_score.com",
        ] {
            let error = read(&[("VANGUARD_TLS_DOMAINS", bad), ("CLOUDFLARE_API_TOKEN", "t")]);
            assert!(error.is_err(), "{bad} accepted");
        }
    }

    #[test]
    fn optional_settings_and_a_redacted_token() {
        let config = read(&[
            ("VANGUARD_TLS_DOMAINS", "example.com"),
            ("CLOUDFLARE_API_TOKEN", "secret-token"),
            ("VANGUARD_ACME_EMAIL", "ops@example.com"),
            ("VANGUARD_ACME_DIRECTORY", "https://localhost:14000/dir"),
            ("VANGUARD_ACME_CA_BUNDLE", "/certs/pebble.pem"),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(config.email.as_deref(), Some("ops@example.com"));
        assert_eq!(config.directory, "https://localhost:14000/dir");
        assert_eq!(config.ca_bundle, Some(PathBuf::from("/certs/pebble.pem")));
        assert!(!format!("{config:?}").contains("secret-token"));
    }
}
