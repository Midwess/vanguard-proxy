//! `ip-restriction`: allows or denies requests by client IP address or CIDR range.
//!
//! Kong reference: 3.9.5, `kong/plugins/ip-restriction/{schema,handler}.lua` and
//! `spec/03-plugins/17-ip-restriction/02-access_spec.lua`. `deny` is checked before
//! `allow`; rejections answer `status` (default `403`) with `message` (default
//! `IP address not allowed: <address>`) in Kong's error body.
//!
//! Intentional differences:
//! - The client address is the socket peer. Kong can use a forwarded address from trusted
//!   proxies; Vanguard does not trust forwarded headers yet.
//! - `status` must be an HTTP status between 100 and 599.

use ipnetwork::IpNetwork;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub allow: Option<Vec<String>>,
    #[serde(default)]
    pub deny: Option<Vec<String>>,
    #[serde(default)]
    pub status: Option<u16>,
    #[serde(default)]
    pub message: Option<String>,
}

impl Config {
    /// The parsed `allow` and `deny` networks; single addresses are full-length prefixes.
    pub fn networks(&self) -> (Vec<IpNetwork>, Vec<IpNetwork>) {
        let parse = |list: &Option<Vec<String>>| {
            list.iter()
                .flatten()
                .filter_map(|entry| entry.parse().ok())
                .collect()
        };
        (parse(&self.allow), parse(&self.deny))
    }

    pub(crate) fn check(&self) -> Result<(), &'static str> {
        if self.allow.is_none() && self.deny.is_none() {
            return Err("at least one of allow or deny must be set");
        }
        for entry in self.allow.iter().chain(self.deny.iter()).flatten() {
            if entry.parse::<IpNetwork>().is_err() {
                return Err("allow and deny entries must be IP addresses or CIDR ranges");
            }
        }
        if self
            .status
            .is_some_and(|status| !(100..=599).contains(&status))
        {
            return Err("status must be between 100 and 599");
        }
        Ok(())
    }
}
