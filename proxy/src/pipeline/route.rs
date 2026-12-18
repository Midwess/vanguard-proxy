use super::exchange::{LocalResponse, MatchedRoute, RequestHead};
use crate::routing::Snapshot;
use hyper::StatusCode;
use sec::{Flow, Mut, Read, Res};
use std::{cell::RefCell, sync::Arc};

/// Kong's message for a request no route matches.
pub const NOT_FOUND: &str = "no Route matched with those values";

/// Matches the request head, client IP and listener against the worker's current
/// snapshot. Caller groups match the client IP, not the TCP peer.
pub async fn select(
    head: Read<'_, RequestHead>,
    active: Res<'_, RefCell<Arc<Snapshot>>>,
    mut matched: Mut<'_, MatchedRoute>,
    mut local: Mut<'_, LocalResponse>,
) -> sec::Result<Flow> {
    let snapshot = active.borrow();
    match snapshot.select(&head.parts, head.client_ip(), head.listener.clone()) {
        Some(route) => {
            matched.set(route);
            Ok(Flow::Continue)
        }
        None => {
            log::debug!(event = "proxy.route_not_found", revision = snapshot.revision, method:% = head.method(); "no matching proxy route");
            local.message(StatusCode::NOT_FOUND, NOT_FOUND);
            Ok(Flow::Stop)
        }
    }
}
