use std::{env, io, net::SocketAddr};

/// Bind addresses for the plaintext proxy and private admin listeners.
pub struct ProxyConfig {
    pub proxy_addr: SocketAddr,
    pub admin_addr: Option<SocketAddr>,
}

impl Default for ProxyConfig {
    fn default() -> Self {
        Self {
            proxy_addr: SocketAddr::from(([127, 0, 0, 1], 8000)),
            admin_addr: Some(([127, 0, 0, 1], 8001).into()),
        }
    }
}

impl ProxyConfig {
    /// Reads bind addresses and allows `VANGUARD_ADMIN_ENABLED=false` for proxy-only instances.
    pub fn from_env() -> io::Result<Self> {
        let defaults = Self::default();
        let admin_enabled = match env::var("VANGUARD_ADMIN_ENABLED").as_deref() {
            Ok("true") | Err(env::VarError::NotPresent) => true,
            Ok("false") => false,
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "VANGUARD_ADMIN_ENABLED must be true or false",
                ));
            }
        };
        let admin_addr = if admin_enabled {
            Some(bind_addr(
                "VANGUARD_ADMIN_ADDR",
                SocketAddr::from(([127, 0, 0, 1], 8001)),
            )?)
        } else {
            None
        };
        Ok(Self {
            proxy_addr: bind_addr("VANGUARD_PROXY_ADDR", defaults.proxy_addr)?,
            admin_addr,
        })
    }
}

fn bind_addr(name: &str, default: SocketAddr) -> io::Result<SocketAddr> {
    match env::var(name) {
        Ok(value) => value.parse().map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{name} must be an IP address and port"),
            )
        }),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{name}: {error}"),
        )),
    }
}
