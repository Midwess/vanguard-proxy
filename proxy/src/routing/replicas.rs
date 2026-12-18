//! Replica destinations and priority tiers compiled into a routing snapshot.

use hyper::{Uri, http::uri::Authority};
use ipnetwork::IpNetwork;
use std::{
    io,
    net::{IpAddr, SocketAddr},
    sync::Arc,
};

/// The proxy listener a connection arrived on.
#[allow(dead_code)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Listener {
    /// Cleartext HTTP/1.1 and h2c (`VANGUARD_PROXY_ADDR`).
    Proxy,
    /// TLS-terminated HTTP/1.1 and HTTP/2.
    ProxyTls,
    /// A configured proxy group, with its transport mode.
    Group { name: Arc<str>, tls: bool },
}

impl Listener {
    /// The listener named in a route's `listeners` column.
    #[allow(dead_code)]
    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "proxy" => Some(Listener::Proxy),
            "proxy_tls" => Some(Listener::ProxyTls),
            name if !name.is_empty() => Some(Listener::Group {
                name: Arc::from(name),
                tls: false,
            }),
            _ => None,
        }
    }

    /// The name used in route `listeners` and in the `vanguard-listener` header.
    pub fn as_str(&self) -> &str {
        match self {
            Listener::Proxy => "proxy",
            Listener::ProxyTls => "proxy_tls",
            Listener::Group { name, .. } => name,
        }
    }

    #[allow(dead_code)]
    pub fn is_tls(&self) -> bool {
        match self {
            Listener::Proxy => false,
            Listener::ProxyTls => true,
            Listener::Group { tls, .. } => *tls,
        }
    }

    pub fn accepts_group(&self, configured: &str) -> bool {
        match self {
            Listener::Proxy => configured == "proxy" || configured == "internal",
            Listener::ProxyTls => configured == "proxy_tls" || configured == "public",
            Listener::Group { name, .. } => name.as_ref() == configured,
        }
    }
}

/// How Vanguard speaks to a replica.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scheme {
    Http,
    Https,
    Grpc,
    Grpcs,
}

impl Scheme {
    fn parse(scheme: &str) -> Option<Self> {
        Some(match scheme {
            "http" => Scheme::Http,
            "https" => Scheme::Https,
            "grpc" => Scheme::Grpc,
            "grpcs" => Scheme::Grpcs,
            _ => return None,
        })
    }

    pub fn is_tls(self) -> bool {
        matches!(self, Scheme::Https | Scheme::Grpcs)
    }

    fn default_port(self) -> u16 {
        if self.is_tls() { 443 } else { 80 }
    }
}

/// Where a connection to the replica goes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Dial {
    /// An IP address: the one Vanguard observed at registration, or an IP literal URL.
    Address(SocketAddr),
    /// A name resolved outside the request path.
    Name { host: Box<str>, port: u16 },
}

/// A replica's complete destination, parsed once per snapshot.
#[derive(Debug)]
pub struct Destination {
    pub scheme: Scheme,
    /// The URL authority: the default `Host` and the TLS verification name.
    pub authority: Authority,
    /// The URL path without a trailing slash, prefixed to forwarded paths.
    pub base_path: Box<str>,
    pub dial: Dial,
    /// For `https` and `grpcs`: the URL host, which the replica's certificate must match
    /// even when Vanguard dials a stored IP. A DNS name or an IP address.
    pub tls_name: Option<Box<str>>,
}

impl Destination {
    /// Parses a stored replica URL. A stored IP is dialed instead of resolving the URL host.
    pub fn parse(url: &str, ip: Option<IpNetwork>) -> io::Result<Self> {
        let uri: Uri = url.parse().map_err(|_| invalid("invalid replica URL"))?;
        let scheme = uri
            .scheme_str()
            .and_then(Scheme::parse)
            .ok_or_else(|| invalid("unsupported replica URL scheme"))?;
        let authority = uri
            .authority()
            .filter(|authority| !authority.as_str().contains('@'))
            .ok_or_else(|| invalid("replica URL needs a host without credentials"))?
            .clone();
        if uri.query().is_some() {
            return Err(invalid("replica URL must not have a query"));
        }
        let port = authority.port_u16().unwrap_or(scheme.default_port());
        let host = authority.host();
        let bare_host = host.trim_start_matches('[').trim_end_matches(']');
        let literal = bare_host.parse::<IpAddr>().ok();
        let tls_name = if scheme.is_tls() {
            rustls::pki_types::ServerName::try_from(bare_host)
                .map_err(|_| invalid("replica URL host is not a valid TLS server name"))?;
            Some(bare_host.into())
        } else {
            None
        };
        let dial = match ip.map(|ip| ip.ip()).or(literal) {
            Some(ip) => Dial::Address(SocketAddr::new(ip, port)),
            None => Dial::Name {
                host: host.into(),
                port,
            },
        };
        Ok(Self {
            scheme,
            base_path: uri.path().trim_end_matches('/').into(),
            authority,
            dial,
            tls_name,
        })
    }
}

/// One registered replica of a service.
#[derive(Debug)]
pub struct Replica {
    /// The client-chosen replica ID: the same app instance has the same ID in every service.
    pub id: Box<str>,
    pub weight: u32,
    pub readiness: Option<Box<ReplicaReadiness>>,
    pub destination: Destination,
}

#[derive(Debug)]
pub struct ReplicaReadiness {
    pub probe: vanguard_postgres::replicas::ReadinessProbe,
    pub service: usize,
}

/// A replica's position in its snapshot. Only valid with the snapshot that issued it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ReplicaIndex(u32);

impl ReplicaIndex {
    pub(super) fn new(index: usize) -> io::Result<Self> {
        u32::try_from(index)
            .map(Self)
            .map_err(|_| invalid("too many replicas"))
    }

    pub(super) fn get(self) -> usize {
        self.0 as usize
    }
}

/// The replicas of a route's groups that share one priority, each counted once.
#[derive(Debug)]
pub struct Tier {
    priority: i32,
    replicas: Box<[ReplicaIndex]>,
}

impl Tier {
    pub(super) fn new(priority: i32, mut replicas: Vec<ReplicaIndex>) -> Self {
        replicas.sort_unstable();
        replicas.dedup();
        Self {
            priority,
            replicas: replicas.into_boxed_slice(),
        }
    }

    pub fn priority(&self) -> i32 {
        self.priority
    }

    pub fn replicas(&self) -> &[ReplicaIndex] {
        &self.replicas
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use super::Listener;

    #[test]
    fn listener_names_round_trip() {
        for listener in [Listener::Proxy, Listener::ProxyTls] {
            assert_eq!(Listener::parse(listener.as_str()), Some(listener));
        }
        assert_eq!(Listener::Proxy.as_str(), "proxy");
        assert_eq!(Listener::ProxyTls.as_str(), "proxy_tls");
    }
}
