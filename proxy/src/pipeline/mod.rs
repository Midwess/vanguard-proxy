//! Runs each request's phases on the worker's SEC orchestrator and builds its response.
//!
//! SEC decides which handlers run and in what order; this module decides when each phase
//! runs relative to I/O. Bodies never enter the exchange.

pub(crate) mod balance;
#[cfg(test)]
mod client_ip_tests;
#[cfg(test)]
mod dispatch_timing;
pub(crate) mod exchange;
pub(crate) mod log;
#[cfg(test)]
mod log_tests;
mod phase;
pub(crate) mod route;
#[cfg(test)]
mod tests;

pub use phase::Phase;

use crate::{
    body::{Completion, OpenExchange, RequestBody, ResponseBody},
    client_ip,
    routing::Router,
    signing::{self, HopOrigin, HopTarget, PendingSignature},
    tunnel::UpstreamUpgrade,
    upstream::{
        forward::{self, ForwardError},
        headers::{
            is_websocket_upgrade, remove_connection_options, remove_hop_by_hop,
            set_websocket_upgrade,
        },
        health::Health,
        pool::Pool,
        tls::UpstreamTls,
    },
};
use exchange::{
    Answer, LocalReply, LocalResponse, MatchedRoute, Outcome, PluginState, RequestHead, RequestIds,
    RequestTimings, ResponseHead, Termination, UpstreamTarget,
};
use futures_util::FutureExt;
use http_body_util::Full;
use hyper::{Method, Request, Response, StatusCode};
use sec::{Components, Orchestrator};
use std::{cell::RefCell, mem, rc::Rc, sync::Arc, time::Instant};
use vanguard_config::TrustedProxies;

/// The built-in schedule. Handler order within a phase follows Kong plugin priorities.
/// Tests substitute their own `Balance` handler to observe the upstream request.
macro_rules! schedule {
    ($balance:path) => {
        ::sec::orchestrator! {
            on $crate::pipeline::Phase::Route {
                async $crate::pipeline::route::select;
            }
            // Plugin handlers follow Kong 3.9.5's priorities, highest first: correlation-id
            // 100001, cors 2000, ip-restriction 990, request-size-limiting 951,
            // rate-limiting 910, request-transformer 801, response-transformer 800.
            // Handlers start in this order and a stop skips the rest (plugins::tests::order).
            on $crate::pipeline::Phase::Access {
                async $crate::plugins::correlation_id::access;
                async $crate::plugins::cors::access;
                async $crate::plugins::ip_restriction::access;
                async $crate::plugins::request_size::access;
                async $crate::plugins::rate_limiting::access;
                async $crate::plugins::request_transformer::access;
                // Service middleware runs after every built-in access plugin.
                async $crate::middleware::access;
            }
            on $crate::pipeline::Phase::Balance {
                async $balance;
            }
            on $crate::pipeline::Phase::Response {
                async $crate::plugins::correlation_id::response;
                async $crate::plugins::cors::response;
                async $crate::plugins::rate_limiting::response;
                async $crate::plugins::response_transformer::response;
                async $crate::middleware::response;
            }
            on $crate::pipeline::Phase::Log {
                async $crate::pipeline::log::complete;
            }
        }
    };
}
pub(crate) use schedule;

/// Phases that run before a response exists, in order, until one answers locally.
const GRPC_STATUS: &str = "grpc-status";

const REQUEST_PHASES: [Phase; 3] = [Phase::Route, Phase::Access, Phase::Balance];

pub type Body = Completion<ResponseBody>;

pub struct RequestPipeline {
    schedule: Orchestrator,
    router: Router,
    ids: RequestIds,
    /// Shared by every worker; empty unless `VANGUARD_TRUSTED_IPS` is set.
    trusted_proxies: Arc<TrustedProxies>,
}

impl RequestPipeline {
    /// Compiles the built-in schedule once per worker. Trusts no proxy until
    /// [`Self::with_trusted_proxies`].
    pub fn new(router: Router) -> sec::Result<Self> {
        let schedule = Orchestrator::new(self::schedule!(balance::select))?;
        Ok(Self::with_schedule(router, schedule))
    }

    pub(crate) fn with_schedule(router: Router, schedule: Orchestrator) -> Self {
        Self {
            schedule,
            router,
            ids: RequestIds::new(),
            trusted_proxies: Arc::default(),
        }
    }

    /// Takes the client IP from `X-Forwarded-For` when the TCP peer is one of these.
    pub fn with_trusted_proxies(self, trusted_proxies: Arc<TrustedProxies>) -> Self {
        Self {
            trusted_proxies,
            ..self
        }
    }

    #[cfg(test)]
    pub(crate) fn router(&self) -> &Router {
        &self.router
    }

    /// Opens the exchange immediately and returns the future that runs it.
    ///
    /// The exchange exists before the first poll, so a request Hyper drops early (a client
    /// that left) still ends with exactly one completion.
    pub fn handle<B: Into<RequestBody>>(
        self: &Rc<Self>,
        request: Request<B>,
        client: exchange::Client,
    ) -> impl Future<Output = Response<Body>> + use<B> {
        let received = Instant::now();
        let (mut parts, body) = request.into_parts();
        // Ingress order: the client IP comes first, from the headers exactly as received.
        // Hop-by-hop headers are addressed to Vanguard, so an `X-Forwarded-For` the client
        // lists in `Connection` still counts here. Anything that removes or changes request
        // headers at ingress must run after this line; `pipeline::client_ip_tests` pins the
        // order.
        let client_ip = client_ip::resolve(client.peer, &parts.headers, &self.trusted_proxies);
        // A client never presents a gateway signature, to a plugin, a callback or an
        // upstream; every value goes, in any letter case.
        parts.headers.remove(signing::SIGNATURE_HEADER);
        // Nor removes a header a plugin or middleware sets: the names it lists in
        // `Connection` go now, before any phase. The fixed hop-by-hop names stay until
        // `Balance`, where the WebSocket check still reads `Upgrade`.
        remove_connection_options(&mut parts.headers);
        let head_only = parts.method == Method::HEAD;
        let mut components = Components::default();
        components.insert_bundle((
            RequestHead::new(parts, client, client_ip, self.ids.next()),
            MatchedRoute::default(),
            LocalResponse::default(),
            ResponseHead::default(),
            RequestTimings::new(received),
            Termination::default(),
            UpstreamTarget::default(),
            PluginState::default(),
        ));
        let open = OpenExchange::new(Rc::clone(self), components, head_only);
        Rc::clone(self).run(open, body.into())
    }

    async fn run(self: Rc<Self>, mut open: OpenExchange, body: RequestBody) -> Response<Body> {
        let exchange = open.components();
        let world = self.router.world();

        let mut reply = None;
        for phase in REQUEST_PHASES {
            if phase == Phase::Balance
                && let Ok(mut head) = exchange.write::<RequestHead>()
            {
                // From here on the head describes the upstream request. The names a client
                // listed in `Connection` went at ingress; only the fixed set goes here.
                let websocket = is_websocket_upgrade(head.parts.version, head.headers());
                remove_hop_by_hop(head.headers_mut());
                if websocket {
                    set_websocket_upgrade(head.headers_mut());
                }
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
        let mut upgrade = None;
        let (answer, (head, body)) = match reply {
            Some(reply) => (Answer::Gateway, local(reply)),
            None => match self.forward(exchange, body).await {
                Ok(response) => {
                    let (mut parts, body) = response.into_parts();
                    upgrade = parts.extensions.remove::<UpstreamUpgrade>();
                    let head = ResponseHead {
                        status: parts.status,
                        headers: parts.headers,
                    };
                    (Answer::Upstream, (head, ResponseBody::Upstream(body)))
                }
                Err(error) => {
                    let route = exchange
                        .read::<MatchedRoute>()
                        .ok()
                        .and_then(|matched| Some(matched.get()?.matched().route_id.to_owned()))
                        .unwrap_or_default();
                    (answer_for(&error), local(forward_error(error, &route)))
                }
            },
        };
        if let Ok(mut termination) = exchange.write::<Termination>() {
            termination.answered(answer);
            // A trailers-only gRPC response carries its status in the head.
            if answer == Answer::Upstream
                && let Some(status) = head.headers.get(GRPC_STATUS)
            {
                termination.grpc_status_from(status);
            }
        }

        let (status, headers) = self.respond(exchange, head).await;
        if let Ok(mut timings) = exchange.write::<RequestTimings>() {
            timings.responded(Instant::now());
        }
        let mut response = Response::new(Completion::new(body, open));
        *response.status_mut() = status;
        *response.headers_mut() = headers;
        if let Some(upgrade) = upgrade {
            // The client connection joins it to the client's side once the 101 is sent.
            response.extensions_mut().insert(upgrade);
        }
        response
    }

    /// Sends the request to the replica `Balance` chose.
    async fn forward(
        &self,
        exchange: &mut Components,
        body: RequestBody,
    ) -> Result<Response<crate::upstream::timeouts::ReadTimeout>, ForwardError> {
        let (route, target) = {
            let matched = exchange.read::<MatchedRoute>();
            let target = exchange.read::<UpstreamTarget>();
            match (matched, target) {
                (Ok(matched), Ok(target)) => (matched.get().cloned(), target.get()),
                _ => (None, None),
            }
        };
        let (Some(route), Some(mut target)) = (route, target) else {
            ::log::error!(event = "proxy.pipeline_failed", error = "no phase produced a response"; "request pipeline failed");
            return Err(ForwardError::InvalidTarget);
        };
        let world = self.router.world();
        let pool = world
            .resource::<RefCell<Pool>>()
            .map_err(|_| ForwardError::InvalidTarget)?;
        let health = world
            .resource::<RefCell<Health>>()
            .map_err(|_| ForwardError::InvalidTarget)?;
        let upstream_tls = world
            .resource::<RefCell<Arc<UpstreamTls>>>()
            .map_err(|_| ForwardError::InvalidTarget)?
            .borrow()
            .clone();
        // Never dial what cannot be signed.
        let Some(key) = route.snapshot().signing_key() else {
            return Err(ForwardError::NoSigningKey);
        };
        let retries = u16::try_from(route.matched().service.retries).unwrap_or(0);
        let mut attempt = 0;
        let connection = loop {
            let (replica, address) = target;
            if let Ok(mut timings) = exchange.write::<RequestTimings>() {
                timings.attempt_started(Instant::now());
            }
            let failure = match forward::connect(
                &pool,
                &upstream_tls,
                &route,
                route.replica(replica),
                address,
                key,
            )
            .await
            {
                Ok(connection) => break connection,
                Err(failure) => failure,
            };
            // Running out of local ports says nothing about the upstream's health.
            if !matches!(&failure, ForwardError::Connect(error) if error.kind() == std::io::ErrorKind::AddrNotAvailable)
            {
                health.borrow_mut().record_failure(address);
            }
            let matched = route.matched();
            ::log::warn!(event = "proxy.upstream_connect_failed", service = matched.service.name.as_str(), route = matched.route, address:% = address, attempt = attempt, category = failure.category(), error:% = failure; "could not connect to upstream replica");
            if !failure.before_sending() || attempt >= retries {
                return Err(failure);
            }
            attempt += 1;
            // Nothing was sent: let Balance choose again without this address.
            if let Ok(mut current) = exchange.write::<UpstreamTarget>() {
                current.reject_current();
            }
            if self
                .schedule
                .dispatch(&Phase::Balance, exchange, world)
                .await
                .is_err()
            {
                return Err(failure);
            }
            let next = exchange.read::<UpstreamTarget>().ok().and_then(|t| t.get());
            match next {
                Some(next) => target = next,
                None => {
                    // No candidate is left; the last connect failure decides the status.
                    if let Ok(mut local) = exchange.write::<LocalResponse>() {
                        local.take();
                    }
                    return Err(failure);
                }
            }
        };
        // The forward is the request's last hop: it takes the next number and every header
        // name middleware set.
        let (parts, rewrite, origin, middleware_headers) = match exchange.write::<RequestHead>() {
            Ok(mut head) => {
                let origin = HopOrigin {
                    request_id: head.id,
                    hop: head.signing.next_hop(),
                    listener: head.listener,
                    client_ip: head.client_ip(),
                };
                let names = head.signing.take_middleware_headers();
                (
                    head.take_parts(),
                    std::mem::take(&mut head.rewrite),
                    origin,
                    names,
                )
            }
            Err(_) => return Err(ForwardError::InvalidTarget),
        };
        let (replica, address) = target;
        let matched = route.matched();
        let signature = PendingSignature {
            key,
            origin,
            service: matched.signed_service,
            replica: &route.replica(replica).id,
            target: HopTarget::Route(matched.route),
            middleware_headers: &middleware_headers,
        };
        let response = forward::send(
            &pool,
            connection,
            &route,
            route.replica(replica),
            parts,
            &rewrite,
            body,
            signature,
        )
        .await;
        if response.is_ok()
            && let Ok(mut timings) = exchange.write::<RequestTimings>()
        {
            timings.upstream_head_received(Instant::now());
        }
        match &response {
            Ok(_) => health.borrow_mut().record_success(address),
            Err(ForwardError::Timeout) => health.borrow_mut().record_failure(address),
            Err(_) => {}
        }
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

fn local(reply: LocalReply) -> (ResponseHead, ResponseBody) {
    ::log::debug!(event = "proxy.local_response", status = reply.status.as_u16(); "answered locally");
    let head = ResponseHead {
        status: reply.status,
        headers: reply.headers,
    };
    (head, ResponseBody::Local(Full::new(reply.body)))
}

fn answer_for(error: &ForwardError) -> Answer {
    match error {
        ForwardError::Timeout => Answer::Timeout,
        ForwardError::ReservedPath | ForwardError::NoSigningKey => Answer::Gateway,
        ForwardError::Connect(_)
        | ForwardError::Upstream(_)
        | ForwardError::UnexpectedUpgrade
        | ForwardError::InvalidTarget => Answer::UpstreamFailed,
    }
}

/// Kong's local responses for upstream failures.
fn forward_error(error: ForwardError, route_id: &str) -> LocalReply {
    let (status, message) = match &error {
        ForwardError::Timeout => (
            StatusCode::GATEWAY_TIMEOUT,
            "The upstream server is timing out",
        ),
        ForwardError::Connect(_) | ForwardError::Upstream(_) | ForwardError::UnexpectedUpgrade => (
            StatusCode::BAD_GATEWAY,
            "An invalid response was received from the upstream server",
        ),
        ForwardError::InvalidTarget => return unexpected_error(),
        ForwardError::ReservedPath => {
            if let Some(suppressed) = crate::repeats::admit("proxy.reserved_path", route_id) {
                ::log::warn!(event = "proxy.reserved_path", route_id = route_id, status = 404, suppressed = suppressed; "refused a request whose upstream path is under /_vanguard/");
            }
            // The same answer as an unmatched route, so the namespace is not advertised.
            let mut local = LocalResponse::default();
            local.message(StatusCode::NOT_FOUND, route::NOT_FOUND);
            return local.take().expect("message sets a reply");
        }
        ForwardError::NoSigningKey => return no_signing_key(),
    };
    if let Some(suppressed) = crate::repeats::admit("proxy.upstream_failed", route_id) {
        ::log::warn!(event = "proxy.upstream_failed", route_id = route_id, status = status.as_u16(), category = error.category(), suppressed = suppressed, error:% = error; "upstream request failed");
    }
    let mut local = LocalResponse::default();
    local.message(status, message);
    local.take().expect("message sets a reply")
}

/// The answer to every hop the snapshot cannot sign: `503`, nothing dialed. Logged at
/// error level, at most once per window on each worker.
pub(crate) fn no_signing_key() -> LocalReply {
    if let Some(suppressed) = crate::repeats::admit("signing.key_unavailable", "") {
        ::log::error!(event = "signing.key_unavailable", status = 503, suppressed = suppressed; "the gateway has no usable signing key; the request was not sent");
    }
    let mut local = LocalResponse::default();
    local.message(
        StatusCode::SERVICE_UNAVAILABLE,
        "The gateway has no signing key",
    );
    local.take().expect("message sets a reply")
}

fn unexpected_error() -> LocalReply {
    let mut local = LocalResponse::default();
    local.message(
        StatusCode::INTERNAL_SERVER_ERROR,
        "An unexpected error occurred",
    );
    local.take().expect("message sets a reply")
}
