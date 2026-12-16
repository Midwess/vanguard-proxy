use crate::{TlsSettings, TrustedProxies};
use std::{env, io, net::SocketAddr, num::NonZeroUsize, thread};

const MAX_PROXY_WORKERS: usize = 32;

/// Listener addresses, worker count, TLS settings, and trusted proxies.
pub struct ProxyConfig {
    pub proxy_addr: SocketAddr,
    pub admin_addr: Option<SocketAddr>,
    pub proxy_workers: NonZeroUsize,
    pub tls: TlsSettings,
    /// `VANGUARD_TRUSTED_IPS`; empty by default, so the client IP is the TCP peer.
    pub trusted_proxies: TrustedProxies,
}

impl Default for ProxyConfig {
    fn default() -> Self {
        Self {
            proxy_addr: SocketAddr::from(([127, 0, 0, 1], 8000)),
            admin_addr: Some(([127, 0, 0, 1], 8001).into()),
            proxy_workers: NonZeroUsize::MIN,
            tls: TlsSettings::default(),
            trusted_proxies: TrustedProxies::default(),
        }
    }
}

impl ProxyConfig {
    /// Reads bind addresses, the admin toggle, `VANGUARD_PROXY_WORKERS`, the TLS
    /// settings ([`TlsSettings::from_env`]), and `VANGUARD_TRUSTED_IPS`
    /// ([`TrustedProxies::from_env`]).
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
            proxy_workers: proxy_workers()?,
            tls: TlsSettings::from_env()?,
            trusted_proxies: TrustedProxies::from_env()?,
        })
    }
}

fn proxy_workers() -> io::Result<NonZeroUsize> {
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("VANGUARD_PROXY_WORKERS must be 1 to {MAX_PROXY_WORKERS}, or auto"),
        )
    };
    match env::var("VANGUARD_PROXY_WORKERS").as_deref() {
        Err(env::VarError::NotPresent) => Ok(NonZeroUsize::MIN),
        Ok("auto") => Ok(thread::available_parallelism()
            .unwrap_or(NonZeroUsize::MIN)
            .min(NonZeroUsize::new(MAX_PROXY_WORKERS).expect("positive worker limit"))),
        Ok(value) => value
            .parse::<NonZeroUsize>()
            .ok()
            .filter(|count| count.get() <= MAX_PROXY_WORKERS)
            .ok_or_else(invalid),
        _ => Err(invalid()),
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
