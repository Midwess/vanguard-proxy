//! Service middleware: one signed, metadata-only callback per request before forwarding.
//!
//! For a service with a binding, the `Access` phase ends with a `POST` to the callback
//! carrying the request's metadata as JSON (never its body), signed with the binding's
//! secret: `Vanguard-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256 of "<t>." + body>`.
//! The callback answers `approve` or `respond`. Anything else fails closed: `504` when
//! the binding's timeout passes, `502` otherwise, and the request is never forwarded.

mod callback;

use crate::{
    pipeline::exchange::{
        LocalResponse, MatchedRoute, PluginState, RequestHead, RequestTimings, ResponseHead,
    },
    upstream::{dns::AddressBook, pool::Pool, tls::UpstreamTls},
};
use callback::{CallbackError, Decision};
use hyper::{StatusCode, header::SET_COOKIE};
use sec::{Flow, Mut, Read, Res};
use std::{cell::RefCell, sync::Arc, time::Instant};

// SEC handlers declare every component and resource they use as a parameter.
#[allow(clippy::too_many_arguments)]
pub async fn access(
    matched: Read<'_, MatchedRoute>,
    mut head: Mut<'_, RequestHead>,
    mut state: Mut<'_, PluginState>,
    pool: Res<'_, RefCell<Pool>>,
    upstream_tls: Res<'_, RefCell<Arc<UpstreamTls>>>,
    addresses: Res<'_, RefCell<Arc<AddressBook>>>,
    mut timings: Mut<'_, RequestTimings>,
    mut local: Mut<'_, LocalResponse>,
) -> sec::Result<Flow> {
    let Some(selected) = matched.get() else {
        return Ok(Flow::Continue);
    };
    let route = selected.matched();
    let Some(binding) = route.middleware else {
        return Ok(Flow::Continue);
    };
    let started = Instant::now();
    let body = serde_json::to_vec(&callback::CallbackRequest::new(&head, &route, binding))
        .map_err(|_| CallbackError::Invalid("unserializable"));
    let upstream_tls = Arc::clone(&upstream_tls.borrow());
    let addresses = Arc::clone(&addresses.borrow());
    let outcome = match body {
        Ok(body) => callback::call(binding, body, &pool, &upstream_tls, &addresses).await,
        Err(error) => Err(error),
    };
    timings.middleware_finished(started.elapsed());
    match outcome {
        Ok(Decision::Approve {
            request_headers,
            response_headers,
        }) => {
            let headers = head.headers_mut();
            // Setting replaces every client-supplied value, so an identity header the
            // callback sets cannot be spoofed by the client; repeated names add values.
            let mut replaced = Vec::new();
            for (name, value) in request_headers.set {
                if replaced.contains(&name) {
                    headers.append(name, value);
                } else {
                    headers.insert(name.clone(), value);
                    replaced.push(name);
                }
            }
            for name in request_headers.remove {
                headers.remove(name);
            }
            if !response_headers.is_empty() {
                state.middleware_response_headers = Some(response_headers);
            }
            Ok(Flow::Continue)
        }
        Ok(Decision::Respond {
            status,
            headers,
            body,
        }) => {
            local.reply(status, headers, body);
            Ok(Flow::Stop)
        }
        Err(error) => {
            if let Some(suppressed) =
                crate::repeats::admit("middleware.callback_failed", route.route_id)
            {
                log::warn!(event = "middleware.callback_failed", service = route.service.name.as_str(), route = route.route, category = error.category(), suppressed = suppressed, error:% = error; "middleware callback failed; the request was not forwarded");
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
            Ok(Flow::Stop)
        }
    }
}

/// Applies the response headers the callback approved, to whatever response the client
/// gets. `Set-Cookie` is added; other headers replace the response's own.
pub async fn response(
    mut state: Mut<'_, PluginState>,
    mut response: Mut<'_, ResponseHead>,
) -> sec::Result<()> {
    let Some(approved) = state.middleware_response_headers.take() else {
        return Ok(());
    };
    // A header map yields each name with its first value, then `None` for the rest.
    let mut current = None;
    for (name, value) in approved {
        match name {
            Some(name) if name != SET_COOKIE => {
                response.headers.insert(name.clone(), value);
                current = Some(name);
            }
            Some(name) => {
                response.headers.append(name.clone(), value);
                current = Some(name);
            }
            None => {
                let name = current.clone().expect("a header map yields a name first");
                response.headers.append(name, value);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod sdk_tests;
#[cfg(test)]
mod tests;
