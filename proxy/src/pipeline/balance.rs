use super::exchange::{LocalResponse, MatchedRoute};
use hyper::StatusCode;
use sec::{Flow, Mut, Read};

/// Chooses an upstream replica. Until upstream forwarding exists, no replica is eligible.
pub async fn select(
    matched: Read<'_, MatchedRoute>,
    mut local: Mut<'_, LocalResponse>,
) -> sec::Result<Flow> {
    if let Some(route) = matched.get() {
        let route = route.matched();
        log::debug!(event = "proxy.no_upstream", service = route.service.name.as_str(), route = route.route, status = 503; "no upstream replica is available");
    }
    local.message(StatusCode::SERVICE_UNAVAILABLE, "Service unavailable");
    Ok(Flow::Stop)
}
