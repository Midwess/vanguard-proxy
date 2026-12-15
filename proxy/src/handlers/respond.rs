use super::route::RouteDecision;
use http_body_util::Empty;
use hyper::{Method, Response, StatusCode, body::Bytes};

pub fn local(method: &Method, decision: sec::Result<RouteDecision>) -> Response<Empty<Bytes>> {
    let status = match decision {
        Ok(RouteDecision {
            revision,
            matched: Some(selected),
        }) => {
            let matched = selected.matched();
            log::debug!(event = "proxy.route_matched", revision = revision, method:% = method, service = matched.service.name.as_str(), route = matched.route, route_id = matched.route_id, status = 503; "route matched; forwarding is not configured yet");
            StatusCode::SERVICE_UNAVAILABLE
        }
        Ok(RouteDecision {
            revision,
            matched: None,
        }) => {
            log::debug!(event = "proxy.route_not_found", revision = revision, method:% = method, status = 404; "no matching proxy route");
            StatusCode::NOT_FOUND
        }
        Err(error) => {
            log::error!(event = "proxy.dispatch_failed", error:% = error, status = 500; "request pipeline failed");
            StatusCode::INTERNAL_SERVER_ERROR
        }
    };
    let mut response = Response::new(Empty::new());
    *response.status_mut() = status;
    response
}
