//! `ip-restriction` (Kong 3.9.5 reference; see `vanguard_plugins::ip_restriction`).
//! Decides on the request's client IP (`RequestHead::client_ip`), like Kong's
//! `binary_remote_addr` after the realip module.

use crate::pipeline::exchange::{LocalResponse, MatchedRoute, RequestHead};
use hyper::StatusCode;
use ipnetwork::IpNetwork;
use sec::{Flow, Mut, Read};
use std::{io, net::IpAddr};
use vanguard_plugins::ip_restriction::Config;

pub struct Compiled {
    allow: Box<[IpNetwork]>,
    deny: Box<[IpNetwork]>,
    status: StatusCode,
    message: Option<Box<str>>,
}

impl Compiled {
    pub fn new(config: &Config) -> io::Result<Self> {
        let (allow, deny) = config.networks();
        let status = StatusCode::from_u16(config.status.unwrap_or(403))
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid status"))?;
        Ok(Self {
            allow: allow.into_boxed_slice(),
            deny: deny.into_boxed_slice(),
            status,
            message: config.message.as_deref().map(Into::into),
        })
    }

    fn permits(&self, client_ip: IpAddr) -> bool {
        let matches =
            |networks: &[IpNetwork]| networks.iter().any(|network| network.contains(client_ip));
        // A denied address is rejected even when an allow entry also covers it.
        !matches(&self.deny) && (self.allow.is_empty() || matches(&self.allow))
    }
}

pub async fn access(
    matched: Read<'_, MatchedRoute>,
    head: Read<'_, RequestHead>,
    mut local: Mut<'_, LocalResponse>,
) -> sec::Result<Flow> {
    let Some(config) = matched.plugins().ip_restriction() else {
        return Ok(Flow::Continue);
    };
    let client_ip = head.client_ip();
    if config.permits(client_ip) {
        return Ok(Flow::Continue);
    }
    let message = match &config.message {
        Some(message) => message.to_string(),
        None => format!("IP address not allowed: {client_ip}"),
    };
    if let Some(suppressed) =
        crate::repeats::admit("plugin.ip_restriction_denied", matched_route_id(&matched))
    {
        log::warn!(event = "plugin.ip_restriction_denied", client_ip:% = client_ip, peer:% = head.peer(), status = config.status.as_u16(), suppressed = suppressed; "{message}");
    }
    local.message(config.status, &message);
    Ok(Flow::Stop)
}

/// Denials are grouped per route in the logs.
fn matched_route_id(matched: &MatchedRoute) -> &str {
    matched.get().map_or("", |route| route.matched().route_id)
}
