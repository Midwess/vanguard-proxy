//! Sends HTTP requests to a Vanguard proxy instance chosen by the [`ProxyDirectory`].
//!
//! A request is retried on another instance only when connecting failed, so no request
//! bytes reached a proxy and a retry cannot run anything twice, whatever the method. Any
//! error after the connection was made is returned as is.

use crate::directory::{DiscoveryError, ProxyDirectory};
use http_body_util::Full;
use hyper::{
    Request, Response,
    body::{Bytes, Incoming},
    http::uri::{PathAndQuery, Scheme},
};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::TokioExecutor,
};

/// The most instances one request is offered to.
pub const MAX_ATTEMPTS: usize = 3;

/// A pooled HTTP/1.1 client for the gateway's cleartext listeners. Clones share the pool.
#[derive(Clone)]
pub struct GatewayHttp {
    directory: ProxyDirectory,
    client: Client<HttpConnector, Full<Bytes>>,
}

impl GatewayHttp {
    pub fn new(directory: ProxyDirectory) -> Self {
        let mut connector = HttpConnector::new();
        connector.set_connect_timeout(Some(directory.options().connect_timeout));
        connector.set_nodelay(true);
        Self {
            directory,
            client: Client::builder(TokioExecutor::new()).build(connector),
        }
    }

    pub fn directory(&self) -> &ProxyDirectory {
        &self.directory
    }

    /// Sends `request` to a proxy instance. Only the path and query of its URI are used;
    /// set `Host` when the route matches on it.
    pub async fn send(
        &self,
        request: Request<Bytes>,
    ) -> Result<Response<Incoming>, DiscoveryError> {
        let (parts, body) = request.into_parts();
        let path = parts
            .uri
            .path_and_query()
            .cloned()
            .unwrap_or_else(|| PathAndQuery::from_static("/"));
        let mut tried = Vec::new();
        let mut last = None;
        let mut attempts = 0;
        while attempts < MAX_ATTEMPTS {
            let target = match self.directory.pick_except(&tried).await {
                Ok(target) => target,
                // Every known instance refused: report the last refusal.
                Err(_) if last.is_some() => break,
                Err(error) => return Err(error),
            };
            attempts += 1;
            let mut attempt = Request::from_parts(parts.clone(), Full::new(body.clone()));
            *attempt.uri_mut() = hyper::Uri::builder()
                .scheme(Scheme::HTTP)
                .authority(target.authority.as_str())
                .path_and_query(path.clone())
                .build()
                .map_err(|error| DiscoveryError::InvalidRequest(error.to_string()))?;
            match self.client.request(attempt).await {
                Ok(response) => return Ok(response),
                Err(error) if error.is_connect() => {
                    self.directory.report_failure(&target);
                    tried.extend(target.id);
                    last = Some(error);
                }
                Err(error) => return Err(DiscoveryError::Request(error)),
            }
        }
        match last {
            Some(last) => Err(DiscoveryError::Unreachable { attempts, last }),
            None => Err(DiscoveryError::NoInstance),
        }
    }
}
