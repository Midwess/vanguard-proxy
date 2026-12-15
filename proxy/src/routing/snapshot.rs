use crate::plugins::{self, CompiledPlugin, RoutePlugins};
use hyper::{
    Method, Request,
    header::{self, HeaderName, HeaderValue},
    http::uri::Authority,
};
use ipnetwork::IpNetwork;
use std::{collections::HashMap, io, net::IpAddr, sync::Arc};
use vanguard_postgres::{
    models::{routes, services},
    routing::SnapshotRows,
};

#[derive(Default)]
pub struct Snapshot {
    pub revision: i64,
    services: Box<[services::Model]>,
    routes: Box<[Route]>,
    networks: Box<[(IpNetwork, usize)]>,
}

struct Route {
    id: String,
    name: String,
    service: usize,
    host: Option<Authority>,
    path_prefix: Option<String>,
    methods: Box<[Method]>,
    headers: Box<[(HeaderName, Box<[HeaderValue]>)]>,
    caller_group: Option<usize>,
    plugins: RoutePlugins,
}

pub struct Matched<'a> {
    pub service: &'a services::Model,
    pub route: &'a str,
    pub route_id: &'a str,
    pub plugins: &'a RoutePlugins,
}

/// Owns the snapshot revision used to choose a route for this request.
pub struct SelectedRoute {
    snapshot: Arc<Snapshot>,
    index: usize,
}

impl SelectedRoute {
    pub fn matched(&self) -> Matched<'_> {
        self.snapshot.matched(self.index)
    }
}

impl Snapshot {
    pub fn compile(mut rows: SnapshotRows) -> io::Result<Self> {
        let service_indices: HashMap<_, _> = rows
            .services
            .iter()
            .enumerate()
            .map(|(index, service)| (service.id.as_str(), index))
            .collect();
        let mut groups = HashMap::new();
        let mut networks = Vec::with_capacity(rows.networks.len());
        for row in rows.networks {
            let next = groups.len();
            let group = *groups.entry(row.caller_group_id).or_insert(next);
            networks.push((row.network, group));
        }
        // Lookup stops at the first matching network; more specific CIDRs must come first.
        networks.sort_unstable_by_key(|(network, _)| std::cmp::Reverse(network.prefix()));

        // Service-level plugins are compiled once and shared by the service's routes;
        // route-level plugins replace them on their own route.
        let mut service_plugins = vec![RoutePlugins::default(); rows.services.len()];
        let mut route_plugins: HashMap<String, Vec<(usize, CompiledPlugin)>> = HashMap::new();
        for row in rows.plugins.iter().filter(|row| row.enabled) {
            let service = *service_indices
                .get(row.service_id.as_str())
                .ok_or_else(|| invalid("plugin references a missing service"))?;
            let plugin = plugins::compile(&row.name, &row.config)?;
            match &row.route_id {
                None => service_plugins[service].set(plugin),
                Some(route) => route_plugins
                    .entry(route.clone())
                    .or_default()
                    .push((service, plugin)),
            }
        }

        rows.routes
            .sort_unstable_by(|a, b| b.priority.cmp(&a.priority).then_with(|| a.id.cmp(&b.id)));
        let routes = rows
            .routes
            .into_iter()
            .map(|route| {
                let service = *service_indices
                    .get(route.service_id.as_str())
                    .ok_or_else(|| invalid("route references a missing service"))?;
                // A caller group can exist with no networks; such a rule never matches.
                let caller_group = route
                    .caller_group_id
                    .as_ref()
                    .map(|id| groups.get(id).copied().unwrap_or(groups.len()));
                let mut plugins = service_plugins[service].clone();
                for (owner, plugin) in route_plugins.remove(&route.id).unwrap_or_default() {
                    if owner != service {
                        return Err(invalid("plugin references a route of another service"));
                    }
                    plugins.set(plugin);
                }
                Route::compile(route, service, caller_group, plugins)
            })
            .collect::<io::Result<Box<[_]>>>()?;
        if !route_plugins.is_empty() {
            return Err(invalid("plugin references a missing route"));
        }

        Ok(Self {
            revision: rows.revision,
            services: rows.services.into_boxed_slice(),
            routes,
            networks: networks.into_boxed_slice(),
        })
    }

    pub fn service_count(&self) -> usize {
        self.services.len()
    }

    pub fn route_count(&self) -> usize {
        self.routes.len()
    }

    pub fn select<B>(
        self: &Arc<Self>,
        request: &Request<B>,
        peer: IpAddr,
    ) -> Option<SelectedRoute> {
        let host = request
            .uri()
            .authority()
            .map(Authority::as_str)
            .or_else(|| {
                request
                    .headers()
                    .get(header::HOST)
                    .and_then(|host| host.to_str().ok())
            });
        let peer = peer.to_canonical();
        let caller_group = self
            .networks
            .iter()
            .find(|(network, _)| network.contains(peer))
            .map(|(_, group)| *group);
        let index = self
            .routes
            .iter()
            .position(|route| route.matches(request, host, caller_group))?;
        Some(SelectedRoute {
            snapshot: Arc::clone(self),
            index,
        })
    }

    fn matched(&self, index: usize) -> Matched<'_> {
        let route = &self.routes[index];
        Matched {
            service: &self.services[route.service],
            route: &route.name,
            route_id: &route.id,
            plugins: &route.plugins,
        }
    }
}

impl Route {
    fn compile(
        route: routes::Model,
        service: usize,
        caller_group: Option<usize>,
        plugins: RoutePlugins,
    ) -> io::Result<Self> {
        let host = route
            .host
            .map(|host| {
                host.parse::<Authority>()
                    .map_err(|_| invalid("invalid route host"))
                    .and_then(|host| {
                        if host.as_str().contains('@') {
                            Err(invalid("invalid route host"))
                        } else {
                            Ok(host)
                        }
                    })
            })
            .transpose()?;
        if route.path_prefix.as_ref().is_some_and(|path| {
            !path.starts_with('/')
                || path.contains(['?', '#'])
                || path.bytes().any(|b| b.is_ascii_control() || b == b' ')
        }) {
            return Err(invalid("invalid route path prefix"));
        }
        let methods = route
            .methods
            .iter()
            .map(|method| {
                Method::from_bytes(method.as_bytes()).map_err(|_| invalid("invalid route method"))
            })
            .collect::<io::Result<Box<[_]>>>()?;
        let headers = route
            .headers
            .as_object()
            .ok_or_else(|| invalid("invalid route headers"))?
            .iter()
            .map(|(name, values)| {
                let name = HeaderName::from_bytes(name.as_bytes())
                    .map_err(|_| invalid("invalid route header name"))?;
                let values = values
                    .as_array()
                    .filter(|values| !values.is_empty())
                    .ok_or_else(|| invalid("invalid route header values"))?;
                let values = values
                    .iter()
                    .map(|value| {
                        let value = value
                            .as_str()
                            .ok_or_else(|| invalid("invalid route header value"))?;
                        HeaderValue::from_str(value)
                            .map_err(|_| invalid("invalid route header value"))
                    })
                    .collect::<io::Result<Box<[_]>>>()?;
                Ok((name, values))
            })
            .collect::<io::Result<Box<[_]>>>()?;
        Ok(Self {
            id: route.id,
            name: route.name,
            service,
            host,
            path_prefix: route.path_prefix,
            methods,
            headers,
            caller_group,
            plugins,
        })
    }

    fn matches<B>(
        &self,
        request: &Request<B>,
        host: Option<&str>,
        caller_group: Option<usize>,
    ) -> bool {
        self.caller_group
            .is_none_or(|group| caller_group == Some(group))
            && self
                .host
                .as_ref()
                .is_none_or(|expected| host.is_some_and(|host| matches_host(expected, host)))
            && self
                .path_prefix
                .as_ref()
                .is_none_or(|path| request.uri().path().starts_with(path))
            && (self.methods.is_empty() || self.methods.contains(request.method()))
            && self.headers.iter().all(|(name, accepted)| {
                request
                    .headers()
                    .get_all(name)
                    .iter()
                    .any(|value| accepted.contains(value))
            })
    }
}

fn matches_host(expected: &Authority, actual: &str) -> bool {
    if expected.port().is_some() {
        return expected.as_str().eq_ignore_ascii_case(actual);
    }
    let hostname = if actual.starts_with('[') {
        actual.find(']').map_or(actual, |end| &actual[..=end])
    } else {
        actual.split_once(':').map_or(actual, |(host, _)| host)
    };
    expected.host().eq_ignore_ascii_case(hostname)
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
