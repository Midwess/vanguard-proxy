use crate::{TlsListenerConfig, TlsSettings, TrustedProxies};
use std::{
    env::{self, VarError},
    io,
    net::SocketAddr,
    num::NonZeroUsize,
    thread,
};

/// One client-facing proxy socket. Group names are the visibility boundary used by routes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProxyPort {
    pub addr: SocketAddr,
    pub group: String,
    pub tls: bool,
}

impl ProxyPort {
    pub fn new(addr: SocketAddr, group: impl Into<String>, tls: bool) -> Self {
        Self {
            addr,
            group: group.into(),
            tls,
        }
    }
}

const MAX_PROXY_WORKERS: usize = 32;
const PROXY_WORKERS_VAR: &str = "VANGUARD_PROXY_WORKERS";
pub const MAX_CONNECTIONS_VAR: &str = "VANGUARD_MAX_CONNECTIONS";
/// Client connections one instance serves at once by default, across its proxy listeners.
pub const DEFAULT_MAX_CONNECTIONS: usize = 1_024;
/// The largest `VANGUARD_MAX_CONNECTIONS` accepted, to catch typos.
const MAX_MAX_CONNECTIONS: usize = 1 << 20;

/// Listener addresses, worker count, TLS settings, and trusted proxies.
pub struct ProxyConfig {
    /// Client-facing proxy sockets from `PORTS`.
    pub ports: Vec<ProxyPort>,
    /// First cleartext proxy address, retained for callers that only need one socket.
    pub proxy_addr: SocketAddr,
    pub admin_addr: Option<SocketAddr>,
    /// `VANGUARD_PROXY_WORKERS`: one worker per available CPU, at most 32, unless set.
    /// [`Default`] keeps one, so tests start a single worker.
    pub proxy_workers: NonZeroUsize,
    /// `VANGUARD_MAX_CONNECTIONS`: client connections the instance holds open at once,
    /// the cleartext and HTTPS listeners together, divided among the workers. At least one
    /// per worker.
    pub max_connections: NonZeroUsize,
    /// Whether `VANGUARD_MAX_CONNECTIONS` was set. A default limit is lowered when the
    /// open-file limit cannot hold it; an explicit one stops startup instead.
    pub max_connections_explicit: bool,
    pub tls: TlsSettings,
    /// `VANGUARD_TRUSTED_IPS`; empty by default, so the client IP is the TCP peer.
    pub trusted_proxies: TrustedProxies,
}

impl Default for ProxyConfig {
    fn default() -> Self {
        Self {
            ports: vec![ProxyPort {
                addr: SocketAddr::from(([127, 0, 0, 1], 8000)),
                group: "internal".to_owned(),
                tls: false,
            }],
            proxy_addr: SocketAddr::from(([127, 0, 0, 1], 8000)),
            admin_addr: Some(([127, 0, 0, 1], 8001).into()),
            proxy_workers: NonZeroUsize::MIN,
            max_connections: NonZeroUsize::new(DEFAULT_MAX_CONNECTIONS).expect("positive default"),
            max_connections_explicit: false,
            tls: TlsSettings::default(),
            trusted_proxies: TrustedProxies::default(),
        }
    }
}

impl ProxyConfig {
    /// Reads `PORTS`, bind addresses, the admin toggle, `VANGUARD_PROXY_WORKERS`,
    /// `VANGUARD_MAX_CONNECTIONS`, the TLS settings ([`TlsSettings::from_env`]), and
    /// `VANGUARD_TRUSTED_IPS` ([`TrustedProxies::from_env`]).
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
        let (proxy_workers, max_connections) =
            capacity_from(|name| env::var(name), thread::available_parallelism)?;
        let proxy_bind = bind_addr("VANGUARD_PROXY_ADDR", defaults.proxy_addr)?;
        let ports = ports_from_env(proxy_bind)?;
        let proxy_addr = ports
            .iter()
            .find(|port| !port.tls)
            .map(|port| port.addr)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "PORTS must include a cleartext proxy port",
                )
            })?;
        let mut tls = TlsSettings::from_env()?;
        if tls.listener.is_none()
            && let Some(port) = ports.iter().find(|port| port.tls)
        {
            tls.listener = Some(TlsListenerConfig {
                addr: port.addr,
                default_certificate: None,
                certificates: Vec::new(),
            });
        }
        Ok(Self {
            ports,
            proxy_addr,
            admin_addr,
            proxy_workers,
            max_connections,
            max_connections_explicit: !matches!(
                env::var(MAX_CONNECTIONS_VAR),
                Err(VarError::NotPresent)
            ),
            tls,
            trusted_proxies: TrustedProxies::from_env()?,
        })
    }
}

fn ports_from_env(default_proxy: SocketAddr) -> io::Result<Vec<ProxyPort>> {
    let Ok(value) = env::var("PORTS") else {
        return Ok(vec![ProxyPort {
            addr: bind_addr("VANGUARD_PROXY_ADDR", default_proxy)?,
            group: "internal".to_owned(),
            tls: false,
        }]);
    };
    let mut ports = ports_from_env_value(&value)?;
    for port in &mut ports {
        port.addr.set_ip(default_proxy.ip());
    }
    Ok(ports)
}

fn ports_from_env_value(value: &str) -> io::Result<Vec<ProxyPort>> {
    let mut ports = Vec::new();
    for record in value
        .split(';')
        .map(str::trim)
        .filter(|record| !record.is_empty())
    {
        let fields: Vec<_> = record.split_whitespace().collect();
        if fields.len() != 3 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "PORTS records must be '<port> <group> <cleartext|tls>' separated by semicolons",
            ));
        }
        let port = fields[0]
            .parse::<u16>()
            .ok()
            .filter(|port| *port != 0)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "PORTS contains an invalid port",
                )
            })?;
        if fields[1].is_empty()
            || !fields[1]
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "PORTS contains an invalid group name",
            ));
        }
        let tls = match fields[2] {
            "cleartext" | "notls" | "plain" | "false" => false,
            "tls" => true,
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "PORTS must use cleartext or tls",
                ));
            }
        };
        ports.push(ProxyPort {
            addr: SocketAddr::from(([127, 0, 0, 1], port)),
            group: fields[1].to_owned(),
            tls,
        });
    }
    if ports.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "PORTS must contain at least one port",
        ));
    }
    let mut seen = std::collections::HashSet::new();
    if ports.iter().any(|port| !seen.insert(port.addr.port())) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "PORTS contains a duplicate record",
        ));
    }
    if ports.iter().any(|port| port.addr.port() == 8001) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "PORTS cannot use the admin port 8001",
        ));
    }
    Ok(ports)
}

/// The worker count and the instance's connection limit. Every worker serves at least one
/// connection: a per-CPU worker count stops at the limit, and an explicit count above it
/// is refused.
fn capacity_from(
    lookup: impl Fn(&str) -> Result<String, VarError>,
    available: impl FnOnce() -> io::Result<NonZeroUsize>,
) -> io::Result<(NonZeroUsize, NonZeroUsize)> {
    let max_connections = max_connections_from(&lookup)?;
    let explicit = matches!(lookup(PROXY_WORKERS_VAR).as_deref(), Ok(value) if value != "auto");
    let workers = proxy_workers_from(&lookup, available)?;
    if workers <= max_connections {
        return Ok((workers, max_connections));
    }
    if explicit {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "{MAX_CONNECTIONS_VAR} ({max_connections}) must be at least {PROXY_WORKERS_VAR} \
                 ({workers}): every worker serves at least one connection"
            ),
        ));
    }
    Ok((max_connections, max_connections))
}

/// Unset means [`DEFAULT_MAX_CONNECTIONS`].
fn max_connections_from(
    lookup: impl Fn(&str) -> Result<String, VarError>,
) -> io::Result<NonZeroUsize> {
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{MAX_CONNECTIONS_VAR} must be a whole number from 1 to {MAX_MAX_CONNECTIONS}"),
        )
    };
    match lookup(MAX_CONNECTIONS_VAR) {
        Err(VarError::NotPresent) => {
            Ok(NonZeroUsize::new(DEFAULT_MAX_CONNECTIONS).expect("positive default"))
        }
        Ok(value) => value
            .parse::<NonZeroUsize>()
            .ok()
            .filter(|limit| limit.get() <= MAX_MAX_CONNECTIONS)
            .ok_or_else(invalid),
        Err(VarError::NotUnicode(_)) => Err(invalid()),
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

    fn capacity(
        workers: Option<&str>,
        limit: Option<&str>,
        available: usize,
    ) -> io::Result<(NonZeroUsize, NonZeroUsize)> {
        capacity_from(
            |name| {
                let value = match name {
                    PROXY_WORKERS_VAR => workers,
                    MAX_CONNECTIONS_VAR => limit,
                    other => panic!("unexpected variable {other}"),
                };
                value.map(str::to_owned).ok_or(VarError::NotPresent)
            },
            || Ok(count(available)),
        )
    }

    #[test]
    fn the_connection_limit_defaults_to_1024_per_instance() {
        let (_, limit) = capacity(None, None, 12).unwrap();
        assert_eq!(limit.get(), 1_024);
        assert_eq!(ProxyConfig::default().max_connections.get(), 1_024);
    }

    #[test]
    fn an_explicit_connection_limit_is_used() {
        assert_eq!(capacity(None, Some("1"), 1).unwrap(), (count(1), count(1)));
        assert_eq!(
            capacity(None, Some("4096"), 8).unwrap(),
            (count(8), count(4096))
        );
        assert_eq!(
            capacity(Some("2"), Some("1048576"), 8).unwrap(),
            (count(2), count(1 << 20))
        );
    }

    #[test]
    fn rejects_connection_limits_that_are_not_1_to_the_maximum() {
        for value in ["0", "1048577", "-1", "", " 10", "1k", "auto", "1e3"] {
            let error = capacity(None, Some(value), 4).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{value:?}");
            assert!(error.to_string().contains(MAX_CONNECTIONS_VAR), "{error}");
        }
        let error =
            max_connections_from(|_| Err(VarError::NotUnicode("\u{fffd}".into()))).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn workers_per_cpu_stop_at_the_connection_limit() {
        for workers in [None, Some("auto")] {
            assert_eq!(
                capacity(workers, Some("4"), 12).unwrap(),
                (count(4), count(4))
            );
            assert_eq!(
                capacity(workers, Some("12"), 12).unwrap(),
                (count(12), count(12))
            );
        }
    }

    #[test]
    fn rejects_more_explicit_workers_than_connections() {
        let error = capacity(Some("8"), Some("4"), 12).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        let message = error.to_string();
        assert!(message.contains(MAX_CONNECTIONS_VAR), "{message}");
        assert!(message.contains(PROXY_WORKERS_VAR), "{message}");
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

    #[test]
    fn parses_semicolon_separated_port_groups() {
        let ports =
            ports_from_env_value("8000 internal cleartext; 8080 public cleartext; 8443 public tls")
                .unwrap();
        assert_eq!(
            ports,
            [
                ProxyPort::new(([127, 0, 0, 1], 8000).into(), "internal", false),
                ProxyPort::new(([127, 0, 0, 1], 8080).into(), "public", false),
                ProxyPort::new(([127, 0, 0, 1], 8443).into(), "public", true),
            ]
        );
    }

    #[test]
    fn rejects_the_admin_port_and_malformed_port_groups() {
        for value in [
            "8001 public cleartext",
            "8000 internal",
            "8000 internal ssl",
            "0 internal cleartext",
            "8000 bad/group cleartext",
        ] {
            assert!(ports_from_env_value(value).is_err(), "{value}");
        }
    }
}
