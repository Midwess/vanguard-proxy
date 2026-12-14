//! Configuration shared by the gateway and development tools.

use std::env::{self, VarError};

mod proxy;
pub use proxy::ProxyConfig;

/// PostgreSQL connection settings. The default matches the local Compose service.
pub struct DatabaseConfig {
    url: String,
}

impl DatabaseConfig {
    /// Uses `DATABASE_URL` when set and the local Compose URL otherwise.
    pub fn from_env() -> Result<Self, VarError> {
        match env::var("DATABASE_URL") {
            Ok(url) => Ok(Self { url }),
            Err(VarError::NotPresent) => Ok(Self::default()),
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
