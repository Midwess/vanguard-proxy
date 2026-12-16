use crate::{TlsSettings, TrustedProxies};
use std::{
    env::{self, VarError},
    io,
    net::SocketAddr,
    num::NonZeroUsize,
    thread,
};

const MAX_PROXY_WORKERS: usize = 32;
const PROXY_WORKERS_VAR: &str = "VANGUARD_PROXY_WORKERS";

/// Listener addresses, worker count, TLS settings, and trusted proxies.
pub struct ProxyConfig {
    pub proxy_addr: SocketAddr,
    pub admin_addr: Option<SocketAddr>,
    /// `VANGUARD_PROXY_WORKERS`: one worker per available CPU, at most 32, unless set.
    /// [`Default`] keeps one, so tests start a single worker.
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
            proxy_workers: proxy_workers_from(
                |name| env::var(name),
                thread::available_parallelism,
            )?,
            tls: TlsSettings::from_env()?,
            trusted_proxies: TrustedProxies::from_env()?,
        })
    }
}

/// Unset and `auto` both mean one worker per available CPU, at most
/// [`MAX_PROXY_WORKERS`], and one when the count is unknown. `1` keeps the single-core
/// footprint.
fn proxy_workers_from(
    lookup: impl Fn(&str) -> Result<String, VarError>,
    available: impl FnOnce() -> io::Result<NonZeroUsize>,
) -> io::Result<NonZeroUsize> {
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{PROXY_WORKERS_VAR} must be 1 to {MAX_PROXY_WORKERS}, or auto"),
        )
    };
    let per_cpu = || {
        available()
            .unwrap_or(NonZeroUsize::MIN)
            .min(NonZeroUsize::new(MAX_PROXY_WORKERS).expect("positive worker limit"))
    };
    match lookup(PROXY_WORKERS_VAR).as_deref() {
        Err(VarError::NotPresent) | Ok("auto") => Ok(per_cpu()),
        Ok(value) => value
            .parse::<NonZeroUsize>()
            .ok()
            .filter(|count| count.get() <= MAX_PROXY_WORKERS)
            .ok_or_else(invalid),
        Err(VarError::NotUnicode(_)) => Err(invalid()),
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

#[cfg(test)]
mod tests {
    use super::*;

    fn count(value: usize) -> NonZeroUsize {
        NonZeroUsize::new(value).unwrap()
    }

    fn read(value: Option<&str>, available: Option<usize>) -> io::Result<NonZeroUsize> {
        proxy_workers_from(
            |name| {
                assert_eq!(name, PROXY_WORKERS_VAR);
                value.map(str::to_owned).ok_or(VarError::NotPresent)
            },
            || {
                available
                    .and_then(NonZeroUsize::new)
                    .ok_or_else(|| io::Error::other("unknown"))
            },
        )
    }

    #[test]
    fn unset_and_auto_use_one_worker_per_available_cpu() {
        for value in [None, Some("auto")] {
            assert_eq!(read(value, Some(1)).unwrap(), count(1), "{value:?}");
            assert_eq!(read(value, Some(12)).unwrap(), count(12), "{value:?}");
            assert_eq!(read(value, Some(32)).unwrap(), count(32), "{value:?}");
        }
    }

    #[test]
    fn unset_and_auto_stop_at_the_worker_limit() {
        for value in [None, Some("auto")] {
            assert_eq!(read(value, Some(33)).unwrap(), count(32), "{value:?}");
            assert_eq!(read(value, Some(192)).unwrap(), count(32), "{value:?}");
        }
    }

    #[test]
    fn unset_and_auto_fall_back_to_one_worker_when_the_cpu_count_is_unknown() {
        for value in [None, Some("auto")] {
            assert_eq!(read(value, None).unwrap(), count(1), "{value:?}");
        }
    }

    #[test]
    fn an_explicit_count_wins_over_the_cpu_count() {
        assert_eq!(read(Some("1"), Some(12)).unwrap(), count(1));
        assert_eq!(read(Some("32"), Some(4)).unwrap(), count(32));
    }

    #[test]
    fn rejects_counts_outside_one_to_the_limit_and_other_text() {
        for value in ["0", "33", "abc", "", " 2", "-1", "AUTO"] {
            let error = read(Some(value), Some(12)).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{value:?}");
            assert!(error.to_string().contains(PROXY_WORKERS_VAR), "{error}");
        }
    }

    #[test]
    fn rejects_a_value_that_is_not_unicode() {
        let error = proxy_workers_from(
            |_| Err(VarError::NotUnicode("\u{fffd}".into())),
            || Ok(count(4)),
        )
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }
}
