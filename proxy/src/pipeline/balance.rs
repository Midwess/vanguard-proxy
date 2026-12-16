use super::exchange::{LocalResponse, MatchedRoute, UpstreamTarget};
use crate::{
    routing::{Dial, Replica},
    upstream::{
        balance::{Balancer, RotationKey, TierChange},
        dns::{AddressBook, AddressCursors},
        health::Health,
    },
};
use hyper::StatusCode;
use sec::{Flow, Mut, Read, Res};
use std::{cell::RefCell, net::SocketAddr, sync::Arc};

/// Chooses a replica by tier and weight, then one of its addresses.
pub async fn select(
    matched: Read<'_, MatchedRoute>,
    balancer: Res<'_, RefCell<Balancer>>,
    cursors: Res<'_, RefCell<AddressCursors>>,
    addresses: Res<'_, RefCell<Arc<AddressBook>>>,
    health: Res<'_, RefCell<Health>>,
    mut target: Mut<'_, UpstreamTarget>,
    mut local: Mut<'_, LocalResponse>,
) -> sec::Result<Flow> {
    let Some(route) = matched.get() else {
        local.message(StatusCode::SERVICE_UNAVAILABLE, "Service unavailable");
        return Ok(Flow::Stop);
    };
    let book = Arc::clone(&addresses.borrow());
    let health = health.borrow();
    let untried = |address: SocketAddr| !target.tried(address) && health.is_healthy(address);
    let picked = balancer.borrow_mut().pick(
        route.snapshot(),
        RotationKey::Route(route.matched().route_id),
        route.tiers(),
        |index| reachable(route.replica(index), &book, untried),
    );
    if let Some(change) = picked.as_ref().and_then(|pick| pick.change) {
        let matched = route.matched();
        log_tier_change(
            TierOwner::Route {
                service: matched.service.name.as_str(),
                route: matched.route,
            },
            change,
        );
    }
    let chosen = picked.and_then(|pick| {
        let index = pick.replica;
        cursors
            .borrow_mut()
            .next(route.replica(index), &book, untried)
            .map(|address| (index, address))
    });
    let Some((index, address)) = chosen else {
        let matched = route.matched();
        if let Some(suppressed) = crate::repeats::admit("proxy.no_upstream", matched.route_id) {
            log::warn!(event = "proxy.no_upstream", service = matched.service.name.as_str(), route = matched.route, status = 503, suppressed = suppressed; "no upstream replica is available");
        }
        local.message(StatusCode::SERVICE_UNAVAILABLE, "Service unavailable");
        return Ok(Flow::Stop);
    };
    target.set(index, address);
    Ok(Flow::Continue)
}

/// Whose tiers changed: a route's, or a named middleware's on its provider.
#[derive(Clone, Copy)]
pub(crate) enum TierOwner<'a> {
    Route {
        service: &'a str,
        route: &'a str,
    },
    Middleware {
        provider: &'a str,
        middleware: &'a str,
    },
}

/// Logged once per change on each worker, not per request.
pub(crate) fn log_tier_change(owner: TierOwner<'_>, change: TierChange) {
    // `log` cannot vary its key-value pairs inside one call.
    match (owner, change) {
        (TierOwner::Route { service, route }, TierChange::Fallback { tier, preferred }) => {
            log::warn!(event = "upstream.tier_fallback", service = service, route = route, tier = tier, preferred_tier = preferred; "requests fell back to a lower replica tier");
        }
        (TierOwner::Route { service, route }, TierChange::Recovered { tier }) => {
            log::info!(event = "upstream.tier_recovered", service = service, route = route, tier = tier; "requests are back on the preferred replica tier");
        }
        (
            TierOwner::Middleware {
                provider,
                middleware,
            },
            TierChange::Fallback { tier, preferred },
        ) => {
            log::warn!(event = "upstream.tier_fallback", provider = provider, middleware = middleware, tier = tier, preferred_tier = preferred; "middleware callbacks fell back to a lower replica tier");
        }
        (
            TierOwner::Middleware {
                provider,
                middleware,
            },
            TierChange::Recovered { tier },
        ) => {
            log::info!(event = "upstream.tier_recovered", provider = provider, middleware = middleware, tier = tier; "middleware callbacks are back on the preferred replica tier");
        }
    }
}

/// Whether the replica has an address this request may still dial.
pub(crate) fn reachable(
    replica: &Replica,
    book: &AddressBook,
    eligible: impl Fn(SocketAddr) -> bool,
) -> bool {
    match &replica.destination.dial {
        Dial::Address(address) => eligible(*address),
        Dial::Name { host, port } => book
            .addresses(host)
            .iter()
            .any(|ip| eligible(SocketAddr::new(*ip, *port))),
    }
}
