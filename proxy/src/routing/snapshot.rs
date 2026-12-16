use super::{
    middleware::MiddlewareBinding,
    replicas::{Destination, Listener, Replica, ReplicaIndex, Tier},
};
use crate::plugins::{self, CompiledPlugin, RoutePlugins};
use hyper::{
    Method,
    header::{self, HeaderName, HeaderValue},
    http::{request, uri::Authority},
};
use ipnetwork::IpNetwork;
use std::{
    cmp::Reverse,
    collections::{BTreeMap, HashMap, HashSet},
    io,
    net::IpAddr,
    sync::Arc,
};
use vanguard_postgres::{
    models::{replica_group_memberships, replica_groups, replicas, routes, services},
    replicas::ReplicaStatus,
    routing::SnapshotRows,
};

#[derive(Default)]
pub struct Snapshot {
    pub revision: i64,
    services: Box<[services::Model]>,
    routes: Box<[Route]>,
    networks: Box<[(IpNetwork, usize)]>,
    /// Caller-group names by the index `networks` maps to, for logs.
    caller_groups: Box<[Box<str>]>,
    replicas: Box<[Replica]>,
    /// Each service's middleware binding, by service index.
    middleware: Box<[Option<MiddlewareBinding>]>,
    /// Managed certificates for the HTTPS listener; not used by request routing.
    certificates: Arc<[crate::tls::ManagedCertificate]>,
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
    /// Replica tiers, highest priority first; empty tiers are omitted.
    tiers: Box<[Tier]>,
    /// `path_prefix` with `strip_path`, or `strip_prefix`.
    strip: Option<String>,
    preserve_host: bool,
    /// Bits of the listeners the route accepts.
    listeners: u8,
}

pub struct Matched<'a> {
    pub service: &'a services::Model,
    pub route: &'a str,
    pub route_id: &'a str,
    pub plugins: &'a RoutePlugins,
    /// The leading part of the path removed before forwarding, if any.
    pub strip: Option<&'a str>,
    pub preserve_host: bool,
    /// The service's middleware binding; requests are forwarded only after it approves.
    pub middleware: Option<&'a MiddlewareBinding>,
}

/// Owns the snapshot revision used to choose a route for this request.
#[derive(Clone)]
pub struct SelectedRoute {
    snapshot: Arc<Snapshot>,
    index: usize,
    /// The client's caller group, whether or not the route requires one.
    caller_group: Option<usize>,
}

impl SelectedRoute {
    pub fn matched(&self) -> Matched<'_> {
        self.snapshot.matched(self.index)
    }

    /// The configuration revision this route was matched in.
    pub fn revision(&self) -> i64 {
        self.snapshot.revision
    }

    pub fn snapshot(&self) -> &Snapshot {
        &self.snapshot
    }

    /// The name of the client's caller group, if its address is in one.
    pub fn caller_group(&self) -> Option<&str> {
        let index = self.caller_group?;
        self.snapshot.caller_groups.get(index).map(AsRef::as_ref)
    }

    /// The route's replica tiers, highest priority first.
    pub fn tiers(&self) -> &[Tier] {
        &self.snapshot.routes[self.index].tiers
    }

    /// A replica named by one of this route's tiers.
    pub fn replica(&self, index: ReplicaIndex) -> &Replica {
        &self.snapshot.replicas[index.get()]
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
        let names: HashMap<_, _> = rows
            .caller_groups
            .iter()
            .map(|group| (group.id.as_str(), group.name.as_str()))
            .collect();
        let mut groups = HashMap::new();
        let mut caller_groups = Vec::new();
        let mut networks = Vec::with_capacity(rows.networks.len());
        for row in rows.networks {
            let next = groups.len();
            let group = *groups.entry(row.caller_group_id).or_insert_with_key(|id| {
                let name = names.get(id.as_str()).copied().unwrap_or(id.as_str());
                caller_groups.push(Box::from(name));
                next
            });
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
            let plugin = plugins::compile(&row.id, &row.name, &row.config)?;
            match &row.route_id {
                None => service_plugins[service].set(plugin),
                Some(route) => route_plugins
                    .entry(route.clone())
                    .or_default()
                    .push((service, plugin)),
            }
        }

        let (replicas, mut tiers) =
            compile_tiers(&mut rows.replicas, &rows.replica_groups, &rows.memberships)?;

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
                let tiers = tiers.remove(&route.id).unwrap_or_default();
                Route::compile(route, service, caller_group, plugins, tiers)
            })
            .collect::<io::Result<Box<[_]>>>()?;
        if !route_plugins.is_empty() {
            return Err(invalid("plugin references a missing route"));
        }

        let mut middleware: Vec<Option<MiddlewareBinding>> = std::iter::repeat_with(|| None)
            .take(rows.services.len())
            .collect();
        for row in &rows.middleware {
            let service = *service_indices
                .get(row.service_id.as_str())
                .ok_or_else(|| invalid("middleware binding references a missing service"))?;
            middleware[service] = Some(MiddlewareBinding::compile(row)?);
        }

        Ok(Self {
            revision: rows.revision,
            services: rows.services.into_boxed_slice(),
            routes,
            networks: networks.into_boxed_slice(),
            caller_groups: caller_groups.into_boxed_slice(),
            replicas,
            middleware: middleware.into_boxed_slice(),
            certificates: rows
                .certificates
                .into_iter()
                .map(|row| crate::tls::ManagedCertificate {
                    domain: row.domain,
                    chain_pem: row.chain_pem,
                    key_pem: row.key_pem,
                })
                .collect(),
        })
    }

    /// The managed certificates stored with this revision.
    pub fn certificates(&self) -> &Arc<[crate::tls::ManagedCertificate]> {
        &self.certificates
    }

    /// Host names that replicas are dialed by; may repeat.
    pub fn dial_names(&self) -> impl Iterator<Item = &str> {
        let callbacks = self
            .middleware
            .iter()
            .flatten()
            .map(|binding| &binding.callback);
        self.replicas
            .iter()
            .map(|replica| &replica.destination)
            .chain(callbacks)
            .filter_map(|destination| match &destination.dial {
                super::replicas::Dial::Name { host, .. } => Some(&**host),
                super::replicas::Dial::Address(_) => None,
            })
    }

    #[cfg(test)]
    pub fn replicas(&self) -> &[Replica] {
        &self.replicas
    }

    /// Every `(route ID, tier priority, replica ID)` the snapshot can balance across.
    pub fn tier_members(&self) -> impl Iterator<Item = (&str, i32, &str)> {
        self.routes.iter().flat_map(move |route| {
            route.tiers.iter().flat_map(move |tier| {
                tier.replicas().iter().map(move |&index| {
                    (
                        route.id.as_str(),
                        tier.priority(),
                        &*self.replicas[index.get()].id,
                    )
                })
            })
        })
    }

    pub fn service_count(&self) -> usize {
        self.services.len()
    }

    pub fn route_count(&self) -> usize {
        self.routes.len()
    }

    pub fn select(
        self: &Arc<Self>,
        request: &request::Parts,
        peer: IpAddr,
        listener: Listener,
    ) -> Option<SelectedRoute> {
        let host = request.uri.authority().map(Authority::as_str).or_else(|| {
            request
                .headers
                .get(header::HOST)
                .and_then(|host| host.to_str().ok())
        });
        let peer = peer.to_canonical();
        let caller_group = self
            .networks
            .iter()
            .find(|(network, _)| network.contains(peer))
            .map(|(_, group)| *group);
        let index = self.routes.iter().position(|route| {
            route.listeners & listener.bit() != 0 && route.matches(request, host, caller_group)
        })?;
        Some(SelectedRoute {
            snapshot: Arc::clone(self),
            index,
            caller_group,
        })
    }

    fn matched(&self, index: usize) -> Matched<'_> {
        let route = &self.routes[index];
        Matched {
            service: &self.services[route.service],
            route: &route.name,
            route_id: &route.id,
            plugins: &route.plugins,
            strip: route.strip.as_deref(),
            preserve_host: route.preserve_host,
            middleware: self.middleware[route.service].as_ref(),
        }
    }
}

impl Route {
    fn compile(
        route: routes::Model,
        service: usize,
        caller_group: Option<usize>,
        plugins: RoutePlugins,
        tiers: Box<[Tier]>,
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
        let strip = match (&route.strip_prefix, route.strip_path) {
            (Some(prefix), _)
                if route
                    .path_prefix
                    .as_deref()
                    .is_some_and(|path| path.starts_with(prefix.as_str())) =>
            {
                Some(prefix.clone())
            }
            (Some(_), _) => {
                return Err(invalid(
                    "strip_prefix must be a leading part of path_prefix",
                ));
            }
            (None, true) => route.path_prefix.clone(),
            (None, false) => None,
        };
        // An empty list accepts every listener.
        let listeners = if route.listeners.is_empty() {
            u8::MAX
        } else {
            route.listeners.iter().try_fold(0, |bits, name| {
                Listener::parse(name)
                    .map(|listener| bits | listener.bit())
                    .ok_or_else(|| invalid("invalid route listener"))
            })?
        };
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
            tiers,
            strip,
            preserve_host: route.preserve_host,
            listeners,
        })
    }

    fn matches(
        &self,
        request: &request::Parts,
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
                .is_none_or(|path| request.uri.path().starts_with(path))
            && (self.methods.is_empty() || self.methods.contains(&request.method))
            && self.headers.iter().all(|(name, accepted)| {
                request
                    .headers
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

/// Each route's priority tiers, by route ID.
type RouteTiers = HashMap<String, Box<[Tier]>>;

/// Parses every `current` replica and groups each route's replicas into priority tiers.
///
/// Replicas with another status receive no new requests: they are skipped before their
/// destinations are parsed, and so are their memberships, so they never make the snapshot
/// invalid. A membership of an unknown replica still does.
fn compile_tiers(
    rows: &mut [replicas::Model],
    groups: &[replica_groups::Model],
    memberships: &[replica_group_memberships::Model],
) -> io::Result<(Box<[Replica]>, RouteTiers)> {
    // Sorted so a tier lists its replicas in a stable order.
    rows.sort_unstable_by(|a, b| (&a.service_id, &a.id).cmp(&(&b.service_id, &b.id)));
    let mut indices = HashMap::with_capacity(rows.len());
    let mut excluded = HashSet::new();
    let mut replicas = Vec::with_capacity(rows.len());
    for row in rows.iter() {
        let key = (row.service_id.as_str(), row.id.as_str());
        if ReplicaStatus::parse(&row.status) != Some(ReplicaStatus::Current) {
            excluded.insert(key);
            continue;
        }
        let weight = u32::try_from(row.weight)
            .ok()
            .filter(|weight| *weight > 0)
            .ok_or_else(|| invalid("replica weight must be positive"))?;
        let index = ReplicaIndex::new(replicas.len())?;
        replicas.push(Replica {
            id: row.id.as_str().into(),
            weight,
            destination: Destination::parse(&row.url, row.ip)?,
        });
        indices.insert(key, index);
    }

    let groups: HashMap<&str, (&str, i32)> = groups
        .iter()
        .map(|group| (group.id.as_str(), (group.route_id.as_str(), group.priority)))
        .collect();
    let mut by_route: HashMap<&str, BTreeMap<Reverse<i32>, Vec<ReplicaIndex>>> = HashMap::new();
    for member in memberships {
        let key = (member.service_id.as_str(), member.replica_id.as_str());
        if excluded.contains(&key) {
            continue;
        }
        let &(route, priority) = groups
            .get(member.replica_group_id.as_str())
            .ok_or_else(|| invalid("membership references a missing replica group"))?;
        let replica = *indices
            .get(&key)
            .ok_or_else(|| invalid("membership references a missing replica"))?;
        by_route
            .entry(route)
            .or_default()
            .entry(Reverse(priority))
            .or_default()
            .push(replica);
    }
    let tiers = by_route
        .into_iter()
        .map(|(route, tiers)| {
            let tiers = tiers
                .into_iter()
                .map(|(Reverse(priority), replicas)| Tier::new(priority, replicas))
                .collect();
            (route.to_owned(), tiers)
        })
        .collect();
    Ok((replicas.into_boxed_slice(), tiers))
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
