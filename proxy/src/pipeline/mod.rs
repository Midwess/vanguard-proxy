//! Runs each request's phases on the worker's SEC orchestrator and builds its response.
//!
//! SEC decides which handlers run and in what order; this module decides when each phase
//! runs relative to I/O. Bodies never enter the exchange.

pub(crate) mod balance;
pub(crate) mod exchange;
pub(crate) mod log;
mod phase;
pub(crate) mod route;
#[cfg(test)]
mod tests;

pub use phase::Phase;

use crate::{
    body::{Completion, OpenExchange},
    routing::Router,
    upstream::headers::remove_hop_by_hop,
};
use exchange::{
    LocalReply, LocalResponse, MatchedRoute, Outcome, RequestHead, RequestTimings, ResponseHead,
    Termination,
};
use futures_util::FutureExt;
use http_body_util::Full;
use hyper::{Method, Request, Response, StatusCode, body::Bytes};
use sec::{Components, Orchestrator};
use std::{mem, net::IpAddr, rc::Rc, time::Instant};

/// The built-in schedule. Handler order within a phase follows Kong plugin priorities.
/// Tests substitute their own `Balance` handler to observe the upstream request.
macro_rules! schedule {
    ($balance:path) => {
        ::sec::orchestrator! {
            on $crate::pipeline::Phase::Route {
                async $crate::pipeline::route::select;
            }
            on $crate::pipeline::Phase::Access {
                async $crate::plugins::correlation_id::access;
                async $crate::plugins::request_size::access;
            }
            on $crate::pipeline::Phase::Balance {
                async $balance;
            }
            on $crate::pipeline::Phase::Response {
                async $crate::plugins::correlation_id::response;
            }
            on $crate::pipeline::Phase::Log {
                async $crate::pipeline::log::complete;
            }
        }
    };
}
pub(crate) use schedule;

/// Phases that run before a response exists, in order, until one answers locally.
const REQUEST_PHASES: [Phase; 3] = [Phase::Route, Phase::Access, Phase::Balance];

pub type ResponseBody = Completion<Full<Bytes>>;

pub struct RequestPipeline {
    schedule: Orchestrator,
    router: Router,
}

impl RequestPipeline {
    /// Compiles the built-in schedule once per worker.
    pub fn new(router: Router) -> sec::Result<Self> {
        let schedule = Orchestrator::new(self::schedule!(balance::select))?;
        Ok(Self::with_schedule(router, schedule))
    }

    pub(crate) fn with_schedule(router: Router, schedule: Orchestrator) -> Self {
        Self { schedule, router }
    }

    #[cfg(test)]
    pub(crate) fn router(&self) -> &Router {
        &self.router
    }

    /// Opens the exchange immediately and returns the future that runs it.
    ///
    /// The exchange exists before the first poll, so a request Hyper drops early (a client
    /// that left) still ends with exactly one completion.
    pub fn handle<B>(
        self: &Rc<Self>,
        request: Request<B>,
        peer: IpAddr,
    ) -> impl Future<Output = Response<ResponseBody>> + use<B> {
        let received = Instant::now();
        let (parts, _body) = request.into_parts();
        let head_only = parts.method == Method::HEAD;
        let mut components = Components::default();
        components.insert_bundle((
            RequestHead { parts, peer },
            MatchedRoute::default(),
            LocalResponse::default(),
            ResponseHead::default(),
            RequestTimings { received },
            Termination::default(),
        ));
        let open = OpenExchange::new(Rc::clone(self), components, head_only);
        Rc::clone(self).run(open)
    }

    async fn run(self: Rc<Self>, mut open: OpenExchange) -> Response<ResponseBody> {
        let exchange = open.components();
        let world = self.router.world();

        let mut reply = None;
        for phase in REQUEST_PHASES {
            if phase == Phase::Balance
                && let Ok(mut head) = exchange.write::<RequestHead>()
            {
                // From here on the head describes the upstream request.
                remove_hop_by_hop(head.headers_mut());
            }
            if let Err(error) = self.schedule.dispatch(&phase, exchange, world).await {
                ::log::error!(event = "proxy.pipeline_failed", phase:? = phase, error:% = error; "request pipeline failed");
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
            ::log::error!(event = "proxy.pipeline_failed", error = "no phase produced a response"; "request pipeline failed");
            unexpected_error()
        });
        ::log::debug!(event = "proxy.local_response", status = status.as_u16(); "answered locally");

        let (status, headers) = self
            .respond(exchange, ResponseHead { status, headers })
            .await;
        let mut response = Response::new(Completion::new(Full::new(body), open));
        *response.status_mut() = status;
        *response.headers_mut() = headers;
        response
    }

    /// Stores the response head in the exchange, lets `Response` handlers edit it for a
    /// matched route, and hands the headers back. The status stays for the `Log` phase.
    async fn respond(
        &self,
        exchange: &mut Components,
        head: ResponseHead,
    ) -> (StatusCode, hyper::HeaderMap) {
        let fallback = match exchange.write::<ResponseHead>() {
            Ok(mut slot) => {
                *slot = head;
                None
            }
            Err(_) => Some(head),
        };
        if let Some(head) = fallback {
            return (head.status, head.headers);
        }
        let matched = exchange
            .read::<MatchedRoute>()
            .is_ok_and(|route| route.get().is_some());
        if matched
            && let Err(error) = self
                .schedule
                .dispatch(&Phase::Response, exchange, self.router.world())
                .await
        {
            ::log::error!(event = "proxy.pipeline_failed", phase = "Response", error:% = error; "response phase failed");
        }
        match exchange.write::<ResponseHead>() {
            Ok(mut slot) => (slot.status, mem::take(&mut slot.headers)),
            Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, hyper::HeaderMap::new()),
        }
    }

    /// Records how the exchange ended and runs the `Log` phase exactly once.
    pub(crate) fn complete(&self, mut exchange: Components, outcome: Outcome) {
        if let Ok(mut termination) = exchange.write::<Termination>() {
            termination.set(outcome);
        }
        // Called from `Drop`, so the dispatch is polled once; `Log` handlers never await.
        match self
            .schedule
            .dispatch(&Phase::Log, &mut exchange, self.router.world())
            .now_or_never()
        {
            Some(Ok(())) => {}
            Some(Err(error)) => {
                ::log::error!(event = "proxy.log_failed", error:% = error; "log phase failed");
            }
            None => {
                ::log::error!(event = "proxy.log_failed", error = "a log handler awaited"; "log phase failed");
            }
        }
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
