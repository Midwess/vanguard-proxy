use crate::routing::{SelectedRoute, Snapshot};
use hyper::Request;
use sec::{Read, Res, ReturnValue};
use std::{cell::RefCell, convert::Infallible, net::IpAddr, sync::Arc};

pub struct RequestHead {
    pub request: Request<()>,
    pub peer: IpAddr,
}

pub struct RouteDecision {
    pub revision: i64,
    pub matched: Option<SelectedRoute>,
}

impl ReturnValue for RouteDecision {
    type Error = Infallible;
}

pub async fn select(
    head: Read<'_, RequestHead>,
    active: Res<'_, RefCell<Arc<Snapshot>>>,
) -> Result<RouteDecision, Infallible> {
    let snapshot = active.borrow();
    Ok(RouteDecision {
        revision: snapshot.revision,
        matched: snapshot.select(&head.request, head.peer),
    })
}
