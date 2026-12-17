//! Named middleware and middleware chains compiled into the routing snapshot.
//!
//! A provider service declares named middleware in its current version's rules; a route's
//! chain names the middleware to call, in order, before forwarding. Names are resolved to
//! indices once per snapshot, so a request never looks a name up.

use super::replicas::Tier;
use hyper::header::HeaderName;
use serde::Deserialize;
use std::{io, time::Duration};
use vanguard_postgres::service_rules::NamedMiddlewareRule;

/// A named middleware's position in its snapshot. Only valid with the snapshot that issued it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MiddlewareIndex(u32);

impl MiddlewareIndex {
    pub(super) fn new(index: usize) -> io::Result<Self> {
        u32::try_from(index)
            .map(Self)
            .map_err(|_| invalid("too many named middleware"))
    }

    pub(super) fn get(self) -> usize {
        self.0 as usize
    }
}

/// A named middleware and the current replicas of the service that provides it.
#[derive(Debug)]
pub struct NamedMiddleware {
    pub name: Box<str>,
    /// The provider, by index in the snapshot's services.
    pub provider: usize,
    /// Under `/_vanguard/`; appended to each replica's base path.
    pub path: Box<str>,
    /// The whole budget of one callback: selection, connect, the retry and the exchange.
    pub timeout: Duration,
    /// Request headers copied into the callback, read after earlier middleware edits.
    pub forward_headers: Box<[HeaderName]>,
    /// The provider's current replicas in this middleware's groups, highest priority first.
    pub tiers: Box<[Tier]>,
}

impl NamedMiddleware {
    pub(super) fn compile(
        rule: &NamedMiddlewareRule,
        provider: usize,
        tiers: Box<[Tier]>,
    ) -> io::Result<Self> {
        if !rule.path.starts_with("/_vanguard/") {
            return Err(invalid("middleware path must be under /_vanguard/"));
        }
        let timeout = Some(u64::from(rule.timeout_ms))
            .filter(|millis| *millis > 0)
            .map(Duration::from_millis)
            .ok_or_else(|| invalid("middleware timeout must be positive"))?;
        let forward_headers = rule
            .forward_headers
            .iter()
            .map(|name| {
                HeaderName::from_bytes(name.as_bytes())
                    .map_err(|_| invalid("invalid middleware forward header"))
            })
            .collect::<io::Result<_>>()?;
        Ok(Self {
            name: rule.name.as_str().into(),
            provider,
            path: rule.path.as_str().into(),
            timeout,
            forward_headers,
            tiers,
        })
    }
}

/// What a matched route runs before forwarding.
#[derive(Debug, PartialEq, Eq)]
pub enum MiddlewareChain {
    /// Called in order. Empty when the route turns middleware off or none is requested.
    Ready(Box<[MiddlewareIndex]>),
    /// A requested name has no current provider. Every request answers `503` naming it,
    /// before any callback runs.
    Unregistered(Box<str>),
}

impl MiddlewareChain {
    /// Resolves `names` in order; the first name without a provider makes the chain
    /// unregistered.
    pub(super) fn resolve(
        names: &[String],
        index: impl Fn(&str) -> Option<MiddlewareIndex>,
    ) -> Self {
        let mut resolved = Vec::with_capacity(names.len());
        for name in names {
            match index(name) {
                Some(found) => resolved.push(found),
                None => return MiddlewareChain::Unregistered(name.as_str().into()),
            }
        }
        MiddlewareChain::Ready(resolved.into_boxed_slice())
    }
}

/// The middleware part of a stored rules document: the service chain, each route's own
/// chain, and the named middleware the service provides. Other fields are read from the
/// materialized tables.
#[derive(Default, Deserialize)]
pub(super) struct MiddlewareRules {
    #[serde(default)]
    pub middleware: Vec<String>,
    #[serde(default)]
    pub provided_middleware: Vec<NamedMiddlewareRule>,
    #[serde(default)]
    pub routes: Vec<RouteChain>,
}

#[derive(Deserialize)]
pub(super) struct RouteChain {
    pub name: String,
    /// `None` inherits the service chain; `Some([])` turns middleware off.
    #[serde(default)]
    pub middleware: Option<Vec<String>>,
}

impl MiddlewareRules {
    /// The chain of the route named `route`: its own list, else the service list.
    pub(super) fn chain(&self, route: &str) -> &[String] {
        self.routes
            .iter()
            .find(|chain| chain.name == route)
            .and_then(|chain| chain.middleware.as_deref())
            .unwrap_or(&self.middleware)
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
