//! `ip-restriction`: allows or denies requests by client IP address or CIDR range.
//!
//! Kong reference: 3.9.5, `kong/plugins/ip-restriction/{schema,handler}.lua` and
//! `spec/03-plugins/17-ip-restriction/02-access_spec.lua`. `deny` is checked before
//! `allow`; rejections answer `status` (default `403`) with `message` (default
//! `IP address not allowed: <address>`) in Kong's error body.
//!
//! The client address is the request's resolved client IP, as in Kong with the realip
//! module: the socket peer, or, when the peer is in `VANGUARD_TRUSTED_IPS`, the address
//! that trusted proxies forwarded in `X-Forwarded-For`, walked from the right with
//! recursion on (Kong's `real_ip_recursive = on`). The message names that address.
//!
//! Intentional differences:
//! - The forwarded header is always `X-Forwarded-For` and recursion is always on; Kong
//!   makes both configurable (`real_ip_header`, default `X-Real-IP`, and
//!   `real_ip_recursive`, default `off`).
//! - Only commas separate `X-Forwarded-For` elements (nginx also splits on spaces), and
//!   the walk examines at most 16 elements of at most 64 bytes; an element it cannot use
//!   stops the walk at the last trusted address.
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
