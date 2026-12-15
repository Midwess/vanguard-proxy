//! Compiles and runs the request schedule on a single proxy worker.

use crate::{
    handlers::{
        respond,
        route::{self, RequestHead, RouteDecision},
    },
    routing::Router,
};
use http_body_util::Empty;
use hyper::{Request, Response, body::Bytes};
use sec::{Components, Orchestrator, Returned};
use std::{io, net::IpAddr};

#[derive(PartialEq)]
struct RequestReceived;

pub struct RequestPipeline {
    schedule: Orchestrator,
    router: Router,
}

impl RequestPipeline {
    pub fn new(router: Router) -> sec::Result<Self> {
        let schedule = Orchestrator::new(sec::orchestrator! {
            on RequestReceived { async route::select; }
        })?;
        Ok(Self { schedule, router })
    }

    pub async fn handle<B>(&self, request: Request<B>, peer: IpAddr) -> Response<Empty<Bytes>> {
        let (parts, _body) = request.into_parts();
        let method = parts.method.clone();
        let mut components = Components::default();
        components.insert_bundle((
            RequestHead {
                request: Request::from_parts(parts, ()),
                peer,
            },
            Returned::<RouteDecision>::default(),
        ));
        let decision = self.select_route(&mut components).await;
        respond::local(&method, decision)
    }

    async fn select_route(&self, components: &mut Components) -> sec::Result<RouteDecision> {
        self.schedule
            .dispatch(&RequestReceived, components, self.router.world())
            .await?;
        match components.write::<Returned<RouteDecision>>()?.take() {
            Some(Ok(decision)) => Ok(decision),
            Some(Err(never)) => match never {},
            None => Err(io::Error::other("route handler did not return a decision").into()),
        }
    }
}
