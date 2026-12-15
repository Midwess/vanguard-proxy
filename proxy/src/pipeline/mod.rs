//! Runs each request's phases on the worker's SEC orchestrator and builds its response.
//!
//! SEC decides which handlers run and in what order; this module decides when each phase
//! runs relative to I/O. Bodies never enter the exchange.

mod balance;
pub(crate) mod exchange;
mod phase;
mod route;
#[cfg(test)]
mod tests;

pub use phase::Phase;

use crate::{routing::Router, upstream::headers::remove_hop_by_hop};
use exchange::{LocalReply, LocalResponse, MatchedRoute, RequestHead, ResponseHead};
use http_body_util::Full;
use hyper::{Request, Response, StatusCode, body::Bytes};
use sec::{Components, Orchestrator};
use std::{mem, net::IpAddr};

/// Phases that run before a response exists, in order, until one answers locally.
const REQUEST_PHASES: [Phase; 3] = [Phase::Route, Phase::Access, Phase::Balance];

pub struct RequestPipeline {
    schedule: Orchestrator,
    router: Router,
}

impl RequestPipeline {
    /// Compiles the built-in schedule once per worker.
    pub fn new(router: Router) -> sec::Result<Self> {
        let schedule = Orchestrator::new(sec::orchestrator! {
            on Phase::Route { async route::select; }
            on Phase::Balance { async balance::select; }
        })?;
        Ok(Self::with_schedule(router, schedule))
    }

    pub(crate) fn with_schedule(router: Router, schedule: Orchestrator) -> Self {
        Self { schedule, router }
    }

    pub async fn handle<B>(&self, request: Request<B>, peer: IpAddr) -> Response<Full<Bytes>> {
        let (parts, _body) = request.into_parts();
        let mut exchange = Components::default();
        exchange.insert_bundle((
            RequestHead { parts, peer },
            MatchedRoute::default(),
            LocalResponse::default(),
            ResponseHead::default(),
        ));
        let world = self.router.world();

        let mut reply = None;
        for phase in REQUEST_PHASES {
            if phase == Phase::Balance
                && let Ok(mut head) = exchange.write::<RequestHead>()
            {
                // From here on the head describes the upstream request.
                remove_hop_by_hop(head.headers_mut());
            }
            if let Err(error) = self.schedule.dispatch(&phase, &mut exchange, world).await {
                log::error!(event = "proxy.pipeline_failed", phase:? = phase, error:% = error; "request pipeline failed");
                reply = Some(unexpected_error());
                break;
            }
            reply = exchange
                .write::<LocalResponse>()
                .ok()
                .and_then(|mut local| local.take());
            if reply.is_some() {
                break;
            }
        }
        let LocalReply {
            status,
            headers,
            body,
        } = reply.unwrap_or_else(|| {
            log::error!(event = "proxy.pipeline_failed", error = "no phase produced a response"; "request pipeline failed");
            unexpected_error()
        });

        let matched = exchange
            .read::<MatchedRoute>()
            .is_ok_and(|route| route.get().is_some());
        let head = if matched {
            self.respond(&mut exchange, ResponseHead { status, headers })
                .await
        } else {
            ResponseHead { status, headers }
        };
        log::debug!(event = "proxy.local_response", status = head.status.as_u16(); "answered locally");

        let mut response = Response::new(Full::new(body));
        *response.status_mut() = head.status;
        *response.headers_mut() = head.headers;
        response
    }

    /// Lets `Response` handlers edit the head of a response for a matched route.
    async fn respond(&self, exchange: &mut Components, head: ResponseHead) -> ResponseHead {
        match exchange.write::<ResponseHead>() {
            Ok(mut slot) => *slot = head,
            Err(_) => return head,
        }
        if let Err(error) = self
            .schedule
            .dispatch(&Phase::Response, exchange, self.router.world())
            .await
        {
            log::error!(event = "proxy.pipeline_failed", phase = "Response", error:% = error; "response phase failed");
        }
        exchange
            .write::<ResponseHead>()
            .map(|mut slot| mem::take(&mut *slot))
            .unwrap_or_default()
    }
}

fn unexpected_error() -> LocalReply {
    let mut local = LocalResponse::default();
    local.message(
        StatusCode::INTERNAL_SERVER_ERROR,
        "An unexpected error occurred",
    );
    local.take().expect("message sets a reply")
}
