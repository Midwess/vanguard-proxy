use super::exchange::{MatchedRoute, RequestHead, RequestTimings, ResponseHead, Termination};
use sec::Read;

/// Emits the single `request.complete` record. Must not await (see [`super::Phase::Log`]).
pub async fn complete(
    head: Read<'_, RequestHead>,
    matched: Read<'_, MatchedRoute>,
    response: Read<'_, ResponseHead>,
    termination: Read<'_, Termination>,
    timings: Read<'_, RequestTimings>,
) -> sec::Result<()> {
    let total_us = u64::try_from(timings.received.elapsed().as_micros()).unwrap_or(u64::MAX);
    let route = matched.get().map(|route| route.matched());
    let (service, route, route_id) = route.map_or(("", "", ""), |route| {
        (route.service.name.as_str(), route.route, route.route_id)
    });
    log::info!(
        event = "request.complete",
        method:% = head.method(),
        service = service,
        route = route,
        route_id = route_id,
        status = response.status.as_u16(),
        outcome = termination.outcome().as_str(),
        total_us = total_us;
        "request complete"
    );
    Ok(())
}
