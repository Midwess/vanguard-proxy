/// The request lifecycle stages dispatched through the worker's SEC orchestrator.
///
/// `Route`, `Access`, and `Balance` run in order until one of them answers locally.
/// `Response` runs for every response of a matched route, including local answers.
/// `Log` runs once per request when its response body finishes or is dropped; its
/// handlers must not await, because the dispatch is polled once from `Drop`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Route,
    Access,
    Balance,
    Response,
    Log,
}
