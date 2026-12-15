use super::exchange::{LocalResponse, MatchedRoute, UpstreamTarget};
use crate::{
    routing::{Dial, Replica},
    upstream::{
        balance::Balancer,
        dns::{AddressBook, AddressCursors},
    },
};
use hyper::StatusCode;
use sec::{Flow, Mut, Read, Res};
use std::{cell::RefCell, sync::Arc};

/// Chooses a replica by tier and weight, then one of its addresses.
pub async fn select(
    matched: Read<'_, MatchedRoute>,
    balancer: Res<'_, RefCell<Balancer>>,
    cursors: Res<'_, RefCell<AddressCursors>>,
    addresses: Res<'_, RefCell<Arc<AddressBook>>>,
    mut target: Mut<'_, UpstreamTarget>,
    mut local: Mut<'_, LocalResponse>,
) -> sec::Result<Flow> {
    let Some(route) = matched.get() else {
        local.message(StatusCode::SERVICE_UNAVAILABLE, "Service unavailable");
        return Ok(Flow::Stop);
    };
    let book = Arc::clone(&addresses.borrow());
    let picked = balancer
        .borrow_mut()
        .pick(route, |index| reachable(route.replica(index), &book));
    let chosen = picked.and_then(|index| {
        cursors
            .borrow_mut()
            .next(route.replica(index), &book, |_| true)
            .map(|address| (index, address))
    });
    let Some((index, address)) = chosen else {
        let matched = route.matched();
        log::warn!(event = "proxy.no_upstream", service = matched.service.name.as_str(), route = matched.route, status = 503; "no upstream replica is available");
        local.message(StatusCode::SERVICE_UNAVAILABLE, "Service unavailable");
        return Ok(Flow::Stop);
    };
    target.set(index, address);
    Ok(Flow::Continue)
}

/// Whether the replica has an address to dial at all.
fn reachable(replica: &Replica, book: &AddressBook) -> bool {
    match &replica.destination.dial {
        Dial::Address(_) => true,
        Dial::Name { host, .. } => !book.addresses(host).is_empty(),
    }
}
