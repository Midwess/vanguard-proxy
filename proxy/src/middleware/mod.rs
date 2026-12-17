//! Named middleware: the matched route's middleware chain, called in order before
//! forwarding, one metadata-only callback per middleware.
//!
//! Each callback is a `POST` of the request's metadata as JSON (never its body) to a
//! current replica of the middleware's provider, at the replica's base path followed by
//! the middleware's path under `/_vanguard/`. The callback answers `approve` or `respond`:
//!
//! - An approval's request header edits apply before the next callback, so later
//!   middleware see them; its response headers merge in chain order.
//! - `respond` stops the chain and answers the client; the upstream is not contacted.
//!
//! Anything else fails closed and the request is never forwarded: `503` when a name has
//! no provider or the gateway has no signing key, `504` when a callback times out, `502`
//! otherwise.
//!
//! Every callback goes over a connection that opened with a connection hello
//! (`crate::hello`) naming the provider's `name@version` and replica, so the provider can
//! tell it came from Vanguard and was meant for it. Headers named `vanguard-*` are
//! Vanguard's own: an approval that sets or removes one is invalid.

mod callback;

use crate::{
    pipeline::exchange::{
        LocalResponse, MatchedRoute, PluginState, RequestHead, RequestTimings, ResponseHead,
    },
    routing::MiddlewareChain,
    upstream::{
        balance::Balancer,
        dns::{AddressBook, AddressCursors},
        health::Health,
        pool::Pool,
        tls::UpstreamTls,
    },
};
use callback::{CallbackError, CallbackRequest, Decision, HeaderEdits, WorkerUpstreams};
use hyper::{HeaderMap, StatusCode, body::Bytes, header::SET_COOKIE};
use sec::{Flow, Mut, Read, Res};
use std::{cell::RefCell, sync::Arc, time::Instant};

/// Runs the matched route's middleware chain. SEC handlers declare every component and
/// resource they use as a parameter: the exchange's head, state, timings and local
/// response, and the worker's pool, balancer, address cursors, health, upstream TLS and
/// address book, which callbacks share with forwarding.
#[allow(clippy::too_many_arguments)]
pub async fn access(
    matched: Read<'_, MatchedRoute>,
    mut head: Mut<'_, RequestHead>,
    mut state: Mut<'_, PluginState>,
    mut timings: Mut<'_, RequestTimings>,
    mut local: Mut<'_, LocalResponse>,
    pool: Res<'_, RefCell<Pool>>,
    balancer: Res<'_, RefCell<Balancer>>,
    cursors: Res<'_, RefCell<AddressCursors>>,
    health: Res<'_, RefCell<Health>>,
    upstream_tls: Res<'_, RefCell<Arc<UpstreamTls>>>,
    addresses: Res<'_, RefCell<Arc<AddressBook>>>,
) -> sec::Result<Flow> {
    let Some(selected) = matched.get() else {
        return Ok(Flow::Continue);
    };
    let route = selected.matched();
    let chain = match route.middleware {
        MiddlewareChain::Ready(chain) if chain.is_empty() => return Ok(Flow::Continue),
        MiddlewareChain::Ready(chain) => chain,
        MiddlewareChain::Unregistered(name) => {
            if let Some(suppressed) = crate::repeats::admit("middleware.unregistered", name) {
                log::warn!(event = "middleware.unregistered", service = route.service.name.as_str(), route = route.route, middleware = &**name, status = 503, suppressed = suppressed; "the route's middleware chain names middleware no service provides; the request was not forwarded");
            }
            local.message(
                StatusCode::SERVICE_UNAVAILABLE,
                &format!("The middleware {name} is not registered"),
            );
            return Ok(Flow::Stop);
        }
    };
    let snapshot = selected.snapshot();
    // No callback connection is opened whose hello cannot be signed.
    let Some(key) = snapshot.signing_key() else {
        let reply = crate::pipeline::no_signing_key();
        local.reply(reply.status, reply.headers, reply.body);
        return Ok(Flow::Stop);
    };
    let started = Instant::now();
    let upstream_tls = Arc::clone(&upstream_tls.borrow());
    let addresses = Arc::clone(&addresses.borrow());
    let upstreams = WorkerUpstreams {
        pool: &pool,
        balancer: &balancer,
        cursors: &cursors,
        health: &health,
        addresses: &addresses,
        upstream_tls: &upstream_tls,
    };
    let mut approved = HeaderMap::new();
    for &index in chain {
        let named = snapshot.named_middleware(index);
        let outcome = match serde_json::to_vec(&CallbackRequest::new(&head, &route, named)) {
            Ok(body) => callback::call(&upstreams, snapshot, index, Bytes::from(body), key).await,
            Err(_) => Err(CallbackError::Invalid("unserializable")),
        };
        match outcome {
            Ok(Decision::Approve {
                request_headers,
                response_headers,
            }) => {
                apply_request_edits(&mut head.parts.headers, request_headers);
                merge_response_headers(&mut approved, response_headers);
            }
            Ok(Decision::Respond {
                status,
                headers,
                body,
            }) => {
                timings.middleware_finished(started.elapsed());
                // The decision's own headers win; earlier `Set-Cookie` values are kept.
                merge_response_headers(&mut approved, headers);
                local.reply(status, approved, body);
                return Ok(Flow::Stop);
            }
            Err(error) => {
                timings.middleware_finished(started.elapsed());
                if let Some(suppressed) =
                    crate::repeats::admit("middleware.callback_failed", &named.name)
                {
                    let provider = snapshot.service(named.provider).name.as_str();
                    log::warn!(event = "middleware.callback_failed", service = route.service.name.as_str(), route = route.route, middleware = &*named.name, provider = provider, category = error.category(), suppressed = suppressed, error:% = error; "middleware callback failed; the request was not forwarded");
                }
                let (status, message) = match error {
                    CallbackError::Timeout => (
                        StatusCode::GATEWAY_TIMEOUT,
                        "The middleware callback is timing out",
                    ),
                    _ => (
                        StatusCode::BAD_GATEWAY,
                        "The middleware callback did not approve the request",
                    ),
                };
                local.message(status, message);
                return Ok(Flow::Stop);
            }
        }
    }
    timings.middleware_finished(started.elapsed());
    if !approved.is_empty() {
        state.middleware_response_headers = Some(approved);
    }
    Ok(Flow::Continue)
}

/// Applies one approval's request header edits. Setting replaces every earlier value, the
/// client's or an earlier middleware's, so an identity header cannot be spoofed; a name
/// repeated within one approval adds values.
fn apply_request_edits(headers: &mut HeaderMap, edits: HeaderEdits) {
    let mut replaced = Vec::new();
    for (name, value) in edits.set {
        if replaced.contains(&name) {
            headers.append(name, value);
        } else {
            headers.insert(name.clone(), value);
            replaced.push(name);
        }
    }
    for name in edits.remove {
        headers.remove(name);
    }
}

/// Merges `later` into `into`. Each header in `later` replaces every earlier value of that
/// name, except `Set-Cookie`, whose values are appended. Repeated values inside `later`
/// are all kept.
fn merge_response_headers(into: &mut HeaderMap, later: HeaderMap) {
    // A header map yields each name with its first value, then `None` for the rest.
    let mut current = None;
    for (name, value) in later {
        match name {
            Some(name) if name != SET_COOKIE => {
                into.insert(name.clone(), value);
                current = Some(name);
            }
            Some(name) => {
                into.append(name.clone(), value);
                current = Some(name);
            }
            None => {
                let name = current.clone().expect("a header map yields a name first");
                into.append(name, value);
            }
        }
    }
}

/// Applies the response headers the chain approved to whatever response the client gets.
/// `Set-Cookie` is added; other headers replace the response's own.
pub async fn response(
    mut state: Mut<'_, PluginState>,
    mut response: Mut<'_, ResponseHead>,
) -> sec::Result<()> {
    if let Some(approved) = state.middleware_response_headers.take() {
        merge_response_headers(&mut response.headers, approved);
    }
    Ok(())
}

#[cfg(test)]
mod e2e_tests;
#[cfg(test)]
mod sdk_tests;
#[cfg(test)]
pub(crate) mod testing;
#[cfg(test)]
mod tests;
