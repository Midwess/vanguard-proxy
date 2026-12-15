use super::exchange::{LocalResponse, MatchedRoute, UpstreamTarget};
use crate::{
    routing::{Dial, Replica},
    upstream::{
        balance::{Balancer, TierChange},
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
    let picked = balancer.borrow_mut().pick(route, |index| {
        reachable(route.replica(index), &book, untried)
    });
    if let Some(change) = picked.as_ref().and_then(|pick| pick.change) {
        log_tier_change(
            route.matched().service.name.as_str(),
            route.matched().route,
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

/// Logged once per change on each worker, not per request.
fn log_tier_change(service: &str, route: &str, change: TierChange) {
    match change {
        TierChange::Fallback { tier, preferred } => {
            log::warn!(event = "upstream.tier_fallback", service = service, route = route, tier = tier, preferred_tier = preferred; "requests fell back to a lower replica tier");
        }
        TierChange::Recovered { tier } => {
            log::info!(event = "upstream.tier_recovered", service = service, route = route, tier = tier; "requests are back on the preferred replica tier");
        }
    }
}

/// Whether the replica has an address this request may still dial.
fn reachable(replica: &Replica, book: &AddressBook, eligible: impl Fn(SocketAddr) -> bool) -> bool {
    match &replica.destination.dial {
        Dial::Address(address) => eligible(*address),
        Dial::Name { host, port } => book
            .addresses(host)
            .iter()
            .any(|ip| eligible(SocketAddr::new(*ip, *port))),
    }
}
