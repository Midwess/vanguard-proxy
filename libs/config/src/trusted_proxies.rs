//! The proxies trusted to report the client address in `X-Forwarded-For`, read from
//! `VANGUARD_TRUSTED_IPS` once at startup, like Kong's `trusted_ips`.

use ipnetwork::IpNetwork;
use std::{
    env::{self, VarError},
    io,
    net::IpAddr,
};

/// The variable holding the trusted proxy list.
pub const TRUSTED_IPS_VAR: &str = "VANGUARD_TRUSTED_IPS";

/// Proxies trusted to report the client address in `X-Forwarded-For`, like Kong's
/// `trusted_ips`. Empty by default: Vanguard trusts nobody, and the client IP is the
/// TCP peer.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TrustedProxies {
    /// Checked at construction: no IPv4-mapped IPv6 entries, which could never match a
    /// canonical address.
    networks: Box<[IpNetwork]>,
}

impl TrustedProxies {
    /// Reads `VANGUARD_TRUSTED_IPS` from the process environment.
    pub fn from_env() -> io::Result<Self> {
        Self::from_lookup(|name| env::var(name))
    }

    /// Reads `VANGUARD_TRUSTED_IPS` through `lookup`. Unset means nobody is trusted.
    pub fn from_lookup(lookup: impl Fn(&str) -> Result<String, VarError>) -> io::Result<Self> {
        match lookup(TRUSTED_IPS_VAR) {
            Ok(list) => Self::parse(&list),
            Err(VarError::NotPresent) => Ok(Self::default()),
            Err(VarError::NotUnicode(_)) => {
                Err(invalid(format!("{TRUSTED_IPS_VAR} must be valid Unicode")))
            }
        }
    }

    /// Comma-separated IP addresses and CIDR blocks. Spaces and tabs around entries and
    /// empty entries are ignored. Errors name the variable and the entry.
    pub fn parse(list: &str) -> io::Result<Self> {
        let mut networks = Vec::new();
        for entry in list.split(',') {
            let entry = entry.trim_matches([' ', '\t']);
            if entry.is_empty() {
                continue;
            }
            let network = entry.parse::<IpNetwork>().map_err(|_| {
                invalid(format!(
                    "{TRUSTED_IPS_VAR} entry '{entry}' must be an IP address or CIDR block"
                ))
            })?;
            if let IpNetwork::V6(v6) = network
                && v6.ip().to_ipv4_mapped().is_some()
            {
                return Err(invalid(format!(
                    "{TRUSTED_IPS_VAR} entry '{entry}' is an IPv4-mapped IPv6 address; write it in IPv4 form"
                )));
            }
            networks.push(network);
        }
        Ok(Self {
            networks: networks.into_boxed_slice(),
        })
    }

    /// Whether no proxy is trusted, the default.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.networks.is_empty()
    }

    /// Whether a trusted network contains `address`, which must be canonical
    /// (`IpAddr::to_canonical`). A linear scan; families never match each other, and host
    /// bits after a network's prefix are ignored.
    #[inline]
    pub fn contains(&self, address: IpAddr) -> bool {
        self.networks
            .iter()
            .any(|network| network.contains(address))
    }

    /// The trusted networks, in the order configured.
    pub fn networks(&self) -> &[IpNetwork] {
        &self.networks
    }

    /// Whether a network has prefix length 0 and so trusts every address of its family.
    pub fn trusts_a_whole_family(&self) -> bool {
        self.networks.iter().any(|network| network.prefix() == 0)
    }
}

fn invalid(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(value: Option<&str>) -> io::Result<TrustedProxies> {
        TrustedProxies::from_lookup(|name| {
            assert_eq!(name, TRUSTED_IPS_VAR);
            value.map(str::to_owned).ok_or(VarError::NotPresent)
        })
    }

    fn ip(text: &str) -> IpAddr {
        text.parse().unwrap()
    }

    fn networks(proxies: &TrustedProxies) -> Vec<String> {
        proxies.networks().iter().map(ToString::to_string).collect()
    }

    #[test]
    fn unset_or_empty_trusts_nobody() {
        for value in [None, Some(""), Some(" , "), Some(",,"), Some("\t")] {
            let proxies = read(value).unwrap();
            assert!(proxies.is_empty(), "{value:?}");
            assert!(!proxies.contains(ip("10.0.0.5")), "{value:?}");
            assert!(!proxies.trusts_a_whole_family(), "{value:?}");
        }
    }

    #[test]
    fn accepts_addresses_and_blocks_of_both_families() {
        let proxies = read(Some("10.0.0.5, 2001:db8:a::/48,")).unwrap();
        assert_eq!(networks(&proxies), ["10.0.0.5/32", "2001:db8:a::/48"]);
        assert!(proxies.contains(ip("10.0.0.5")));
        assert!(!proxies.contains(ip("10.0.0.6")));
        assert!(proxies.contains(ip("2001:db8:a:ffff::1")));
        assert!(!proxies.contains(ip("2001:db8:b::1")));

        let bare_v6 = read(Some("2001:db8::7")).unwrap();
        assert_eq!(networks(&bare_v6), ["2001:db8::7/128"]);
        assert!(bare_v6.contains(ip("2001:db8::7")));
        assert!(!bare_v6.contains(ip("2001:db8::8")));
    }

    #[test]
    fn ignores_spaces_tabs_trailing_commas_and_duplicates() {
        let proxies = read(Some(" \t10.0.0.0/8 ,\t192.168.0.0/16\t, 10.0.0.0/8 , ")).unwrap();
        assert_eq!(
            networks(&proxies),
            ["10.0.0.0/8", "192.168.0.0/16", "10.0.0.0/8"]
        );
        assert!(proxies.contains(ip("10.200.0.1")));
        assert!(proxies.contains(ip("192.168.4.4")));
    }

    #[test]
    fn rejects_entries_that_are_not_addresses_or_blocks_and_names_them() {
        for (list, entry) in [
            ("10.0.0.0/8, lb.internal", "lb.internal"),
            ("unix:", "unix:"),
            ("10.0.0.0/33", "10.0.0.0/33"),
            ("garbage", "garbage"),
            ("10.0.0.1 10.0.0.2", "10.0.0.1 10.0.0.2"),
        ] {
            let error = read(Some(list)).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{list}");
            let message = error.to_string();
            assert!(message.contains(TRUSTED_IPS_VAR), "{message}");
            assert!(message.contains(&format!("'{entry}'")), "{message}");
        }
    }

    #[test]
    fn rejects_ipv4_mapped_entries_and_asks_for_the_ipv4_form() {
        for entry in ["::ffff:10.0.0.1", "::ffff:10.0.0.0/104", "::ffff:0:0/96"] {
            let error = read(Some(&format!("10.0.0.0/8, {entry}"))).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{entry}");
            let message = error.to_string();
            assert!(message.contains(&format!("'{entry}'")), "{message}");
            assert!(message.contains("IPv4 form"), "{message}");
        }
    }

    #[test]
    fn rejects_a_value_that_is_not_unicode() {
        let error = TrustedProxies::from_lookup(|_| Err(VarError::NotUnicode("\u{fffd}".into())))
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains(TRUSTED_IPS_VAR), "{error}");
    }

    #[test]
    fn families_never_cross_and_host_bits_are_ignored() {
        let v4 = TrustedProxies::parse("0.0.0.0/0").unwrap();
        assert!(v4.contains(ip("203.0.113.7")));
        assert!(
            !v4.contains(ip("2001:db8::1")),
            "0.0.0.0/0 alone trusts no IPv6"
        );
        assert!(!v4.contains(ip("::")));
        assert!(v4.trusts_a_whole_family());

        let v6 = TrustedProxies::parse("::/0").unwrap();
        assert!(v6.contains(ip("2001:db8::1")));
        assert!(!v6.contains(ip("203.0.113.7")));
        assert!(v6.trusts_a_whole_family());

        // Host bits after the prefix are ignored when matching, as in nginx.
        let host_bits = TrustedProxies::parse("10.0.0.5/8").unwrap();
        assert!(host_bits.contains(ip("10.9.9.9")));
        assert!(!host_bits.contains(ip("11.0.0.5")));
        assert!(!host_bits.trusts_a_whole_family());
    }
}
