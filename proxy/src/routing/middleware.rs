//! Service middleware bindings compiled into the routing snapshot.

use super::replicas::{Destination, Scheme};
use hyper::header::HeaderName;
use std::{io, time::Duration};
use vanguard_postgres::models::middleware_bindings;

/// Where a service's callback goes and how Vanguard calls it.
pub struct MiddlewareBinding {
    /// Dialed, resolved, and pooled like a replica.
    pub callback: Destination,
    pub timeout: Duration,
    /// Request headers copied into the callback, such as credentials.
    pub forward_headers: Box<[HeaderName]>,
    /// Signs callbacks. `None` for bindings stored before secrets existed; their
    /// requests fail closed.
    pub key: Option<ring::hmac::Key>,
}

impl MiddlewareBinding {
    pub fn compile(row: &middleware_bindings::Model) -> io::Result<Self> {
        let callback = Destination::parse(&row.callback_url, None)?;
        if !matches!(callback.scheme, Scheme::Http | Scheme::Https) {
            return Err(invalid("middleware callback URL must be http or https"));
        }
        let timeout = u64::try_from(row.timeout_ms)
            .ok()
            .filter(|millis| *millis > 0)
            .map(Duration::from_millis)
            .ok_or_else(|| invalid("middleware timeout must be positive"))?;
        let forward_headers = row
            .forward_headers
            .iter()
            .map(|name| {
                HeaderName::from_bytes(name.as_bytes())
                    .map_err(|_| invalid("invalid middleware forward header"))
            })
            .collect::<io::Result<_>>()?;
        let key = row
            .signing_secret
            .as_deref()
            .map(|secret| ring::hmac::Key::new(ring::hmac::HMAC_SHA256, secret));
        Ok(Self {
            callback,
            timeout,
            forward_headers,
            key,
        })
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
