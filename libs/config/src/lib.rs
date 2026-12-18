//! Configuration shared by the gateway and development tools.

use std::{
    env::{self, VarError},
    io,
};

mod instance;
mod managed_tls;
mod proxy;
mod tls;
mod trusted_proxies;
pub use instance::InstanceConfig;
pub use managed_tls::{LETS_ENCRYPT, ManagedTlsConfig};
pub use proxy::{DEFAULT_MAX_CONNECTIONS, MAX_CONNECTIONS_VAR, ProxyConfig, ProxyPort};
pub use tls::{CertificateFiles, TlsListenerConfig, TlsSettings};
pub use trusted_proxies::{TRUSTED_IPS_VAR, TrustedProxies};

/// PostgreSQL connection settings. The default matches the local Compose service.
pub struct DatabaseConfig {
    url: String,
}

impl DatabaseConfig {
    /// Uses `DATABASE_URL` when set and the local Compose URL otherwise.
    pub fn from_env() -> Result<Self, VarError> {
        Self::from_var("DATABASE_URL", || Ok(Self::default()))
    }

    /// Uses the proxy reader URL, falling back to `DATABASE_URL` for local development.
    pub fn for_proxy() -> Result<Self, VarError> {
        Self::from_var("VANGUARD_PROXY_DATABASE_URL", Self::from_env)
    }

    /// Defaults to migrating on admin-enabled instances using the schema owner's URL.
    pub fn for_startup_migrations(admin_enabled: bool) -> io::Result<Option<Self>> {
        let enabled = match env::var("VANGUARD_AUTO_MIGRATE").as_deref() {
            Ok("true") => true,
            Ok("false") => false,
            Err(VarError::NotPresent) => admin_enabled,
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "VANGUARD_AUTO_MIGRATE must be true or false",
                ));
            }
        };
        enabled
            .then(|| Self::from_var("VANGUARD_MIGRATION_DATABASE_URL", Self::from_env))
            .transpose()
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "invalid migration database configuration",
                )
            })
    }

    fn from_var(
        name: &str,
        fallback: impl FnOnce() -> Result<Self, VarError>,
    ) -> Result<Self, VarError> {
        match env::var(name) {
            Ok(url) => Ok(Self { url }),
            Err(VarError::NotPresent) => fallback(),
            Err(error) => Err(error),
        }
    }

    /// Returns the connection URL, which may contain credentials.
    pub fn url(&self) -> &str {
        &self.url
    }
}

impl Default for DatabaseConfig {
    fn default() -> Self {
        Self {
            url: "postgres://admin:shh@127.0.0.1:5432/vanguard_proxy".to_owned(),
        }
    }
}
