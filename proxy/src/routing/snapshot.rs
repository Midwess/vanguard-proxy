use super::{
    middleware::{MiddlewareChain, MiddlewareIndex, MiddlewareRules, NamedMiddleware},
    replicas::{Destination, Listener, Replica, ReplicaIndex, ReplicaReadiness, Tier},
};
use crate::{
    hello::SigningKey,
    plugins::{self, CompiledPlugin, RoutePlugins},
    upstream::balance::RotationKey,
};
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
    replicas::{ReadinessProbe, ReplicaStatus},
    routing::SnapshotRows,
    service_rules::ReplicaGroupRule,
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
    /// Every name a current version provides, with its provider's current replicas.
    named_middleware: Box<[NamedMiddleware]>,
    /// Managed certificates for the HTTPS listener; not used by request routing.
    certificates: Arc<[crate::tls::ManagedCertificate]>,
    /// Signs connection hellos. `None` when no active key exists or the row is unusable:
    /// every forward and callback then answers `503` without dialing.
    signing_key: Option<SigningKey>,
    /// `name@current_version` by service index, the service a connection hello names.
    /// Empty for a service with no current version, which has no routes or middleware.
    signed_services: Box<[Box<str>]>,
    /// The IDs of the enabled `rate-limiting` plugins, whose `local` counters are per
    /// worker.
    rate_limiting_plugins: Box<[Box<str>]>,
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
    /// Group names of the listeners the route accepts. Empty means every configured group.
    listeners: Box<[Box<str>]>,
    /// The named middleware called before forwarding, in order.
    middleware: MiddlewareChain,
}

pub struct Matched<'a> {
    pub service: &'a services::Model,
    /// `name@version` of the version the request is routed under, for connection hellos.
    pub signed_service: &'a str,
    pub route: &'a str,
    pub route_id: &'a str,
    pub plugins: &'a RoutePlugins,
    /// The leading part of the path removed before forwarding, if any.
    pub strip: Option<&'a str>,
    pub preserve_host: bool,
    /// The route's middleware chain; requests are forwarded only after every middleware
    /// in it approves.
    pub middleware: &'a MiddlewareChain,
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
    #[allow(dead_code)]
    pub fn compile(rows: SnapshotRows) -> io::Result<Self> {
        Self::compile_with_groups(rows, &["proxy".to_owned(), "proxy_tls".to_owned()])
    }

    pub fn compile_with_groups(mut rows: SnapshotRows, groups: &[String]) -> io::Result<Self> {
        for route in &rows.routes {
            if route
                .listeners
                .iter()
                .any(|listener| !groups.iter().any(|group| group == listener))
            {
                return Err(invalid(
                    "route names a proxy port group that is not configured",
                ));
            }
        }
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

        let rate_limiting_plugins = rows
            .plugins
            .iter()
            .filter(|row| row.enabled && row.name == "rate-limiting")
            .map(|row| row.id.as_str().into())
            .collect();
        let signing_key = compile_signing_key(rows.signing_key.as_ref());
        let signed_services = rows
            .services
            .iter()
            .map(|service| match &service.current_version {
                Some(version) => format!("{}@{version}", service.name).into_boxed_str(),
                None => Box::default(),
            })
            .collect();

        let (replicas, mut tiers, provider_groups) = compile_tiers(
            &mut rows.replicas,
            &rows.replica_groups,
            &rows.memberships,
            &service_indices,
        )?;

        // Each service's chains and provided middleware, from its current version's rules.
        let mut middleware_rules: Vec<MiddlewareRules> =
            std::iter::repeat_with(MiddlewareRules::default)
                .take(rows.services.len())
                .collect();
        for version in &rows.current_versions {
            let service = *service_indices
                .get(version.service_id.as_str())
                .ok_or_else(|| invalid("service version references a missing service"))?;
            middleware_rules[service] = serde::Deserialize::deserialize(&version.rules)
                .map_err(|_| invalid("invalid stored service rules"))?;
        }
        let mut named_middleware = Vec::new();
        let mut middleware_names: HashMap<&str, MiddlewareIndex> = HashMap::new();
        for (provider, rules) in middleware_rules.iter().enumerate() {
            let service_id = rows.services[provider].id.as_str();
            for rule in &rules.provided_middleware {
                let index = MiddlewareIndex::new(named_middleware.len())?;
                if middleware_names.insert(&rule.name, index).is_some() {
                    return Err(invalid("middleware name provided by two services"));
                }
                let tiers = provider_tiers(&provider_groups, service_id, &rule.replica_groups);
                named_middleware.push(NamedMiddleware::compile(rule, provider, tiers)?);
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
                let tiers = tiers.remove(&route.id).unwrap_or_default();
                let chain = middleware_rules[service].chain(&route.name);
                let middleware =
                    MiddlewareChain::resolve(chain, |name| middleware_names.get(name).copied());
                Route::compile(route, service, caller_group, plugins, tiers, middleware)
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
            caller_groups: caller_groups.into_boxed_slice(),
            replicas,
            named_middleware: named_middleware.into_boxed_slice(),
            certificates: rows
                .certificates
                .into_iter()
                .map(|row| crate::tls::ManagedCertificate {
                    domain: row.domain,
                    chain_pem: row.chain_pem,
                    key_pem: row.key_pem,
                })
                .collect(),
            signing_key,
            signed_services,
            rate_limiting_plugins,
        })
    }

    /// The IDs of the enabled `rate-limiting` plugins. Each counts per worker (the
    /// `local` policy, the only one).
    pub fn rate_limiting_plugins(&self) -> &[Box<str>] {
        &self.rate_limiting_plugins
    }

    /// The key every hop is signed with; `None` makes every hop fail closed.
    pub fn signing_key(&self) -> Option<&SigningKey> {
        self.signing_key.as_ref()
    }

    /// `name@version` of a service's current version, such as a middleware provider.
    pub fn signed_service(&self, service: usize) -> &str {
        &self.signed_services[service]
    }

    /// The managed certificates stored with this revision.
    pub fn certificates(&self) -> &Arc<[crate::tls::ManagedCertificate]> {
        &self.certificates
    }

    /// Host names that replicas are dialed by; may repeat. Middleware providers are
    /// services, so their replicas are among them.
    pub fn dial_names(&self) -> impl Iterator<Item = &str> {
        self.replicas
            .iter()
            .filter_map(|replica| match &replica.destination.dial {
                super::replicas::Dial::Name { host, .. } => Some(&**host),
                super::replicas::Dial::Address(_) => None,
            })
    }

    #[cfg(test)]
    pub fn replicas(&self) -> &[Replica] {
        &self.replicas
    }

    /// Every `(rotation, tier priority, replica ID)` the snapshot can balance across: the
    /// tiers of every route and of every named middleware.
    pub fn tier_members(&self) -> impl Iterator<Item = (RotationKey<'_>, i32, &str)> {
        let routes = self
            .routes
            .iter()
            .map(|route| (RotationKey::Route(&route.id), &*route.tiers));
        let middleware = self.named_middleware.iter().map(|named| {
            let key = RotationKey::Middleware {
                provider: &self.services[named.provider].id,
                name: &named.name,
            };
            (key, &*named.tiers)
        });
        routes.chain(middleware).flat_map(move |(key, tiers)| {
            tiers.iter().flat_map(move |tier| {
                tier.replicas()
                    .iter()
                    .map(move |&index| (key, tier.priority(), &*self.replicas[index.get()].id))
            })
        })
    }

    /// A named middleware of this snapshot.
    pub fn named_middleware(&self, index: MiddlewareIndex) -> &NamedMiddleware {
        &self.named_middleware[index.get()]
    }

    /// A service of this snapshot, such as a middleware provider.
    pub fn service(&self, index: usize) -> &services::Model {
        &self.services[index]
    }

    /// A replica named by one of this snapshot's tiers.
    pub fn replica(&self, index: ReplicaIndex) -> &Replica {
        &self.replicas[index.get()]
    }

    pub fn service_count(&self) -> usize {
        self.services.len()
    }

    /// Replicas that opted into an explicit readiness probe.
    pub fn readiness_targets(&self) -> impl Iterator<Item = (&ReplicaReadiness, &Destination)> {
        self.replicas.iter().filter_map(|replica| {
            replica
                .readiness
                .as_deref()
                .map(|target| (target, &replica.destination))
        })
    }

    pub fn route_count(&self) -> usize {
        self.routes.len()
    }

    /// The first route matching the request on `listener`. Caller groups match
    /// `client_ip`, the request's resolved client IP.
    pub fn select(
        self: &Arc<Self>,
        request: &request::Parts,
        client_ip: IpAddr,
        listener: Listener,
    ) -> Option<SelectedRoute> {
        let host = request.uri.authority().map(Authority::as_str).or_else(|| {
            request
                .headers
                .get(header::HOST)
                .and_then(|host| host.to_str().ok())
        });
        let client_ip = client_ip.to_canonical();
        let caller_group = self
            .networks
            .iter()
            .find(|(network, _)| network.contains(client_ip))
            .map(|(_, group)| *group);
        let index = self.routes.iter().position(|route| {
            (route.listeners.is_empty()
                || route
                    .listeners
                    .iter()
                    .any(|group| listener.accepts_group(group)))
                && route.matches(request, host, caller_group)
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
            signed_service: &self.signed_services[route.service],
            route: &route.name,
            route_id: &route.id,
            plugins: &route.plugins,
            strip: route.strip.as_deref(),
            preserve_host: route.preserve_host,
            middleware: &route.middleware,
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
        middleware: MiddlewareChain,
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
        let listeners = route
            .listeners
            .iter()
            .map(|name| name.as_str().into())
            .collect::<Box<[_]>>();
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
            middleware,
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

/// Each service's current replicas by the replica group names they list, for the tiers of
/// the named middleware the service provides.
type ProviderGroups<'r> = HashMap<(&'r str, &'r str), Vec<ReplicaIndex>>;

/// Parses every `current` replica and groups it into priority tiers: each route's tiers
/// from its group memberships, and, by group name, the members of every group a named
/// middleware may declare.
///
/// Replicas with another status receive no new requests: they are skipped before their
/// destinations are parsed, and so are their memberships, so they never make the snapshot
/// invalid. A membership of an unknown replica still does.
fn compile_tiers<'r>(
    rows: &'r mut [replicas::Model],
    groups: &[replica_groups::Model],
    memberships: &[replica_group_memberships::Model],
    services: &HashMap<&str, usize>,
) -> io::Result<(Box<[Replica]>, RouteTiers, ProviderGroups<'r>)> {
    // Sorted so a tier lists its replicas in a stable order.
    rows.sort_unstable_by(|a, b| (&a.service_id, &a.id).cmp(&(&b.service_id, &b.id)));
    let rows: &'r [replicas::Model] = rows;
    let mut indices = HashMap::with_capacity(rows.len());
    let mut excluded = HashSet::new();
    let mut replicas = Vec::with_capacity(rows.len());
    let mut provider_groups: ProviderGroups<'r> = HashMap::new();
    for row in rows {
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
        let readiness = ReadinessProbe::of(row)
            .map(|probe| {
                let service = *services
                    .get(row.service_id.as_str())
                    .ok_or_else(|| invalid("readiness probe references a missing service"))?;
                Ok::<_, io::Error>(Box::new(ReplicaReadiness { probe, service }))
            })
            .transpose()?;
        replicas.push(Replica {
            id: row.id.as_str().into(),
            weight,
            readiness,
            destination: Destination::parse(&row.url, row.ip)?,
        });
        indices.insert(key, index);
        for group in &row.groups {
            provider_groups
                .entry((row.service_id.as_str(), group.as_str()))
                .or_default()
                .push(index);
        }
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
        .map(|(route, tiers)| (route.to_owned(), into_tiers(tiers)))
        .collect();
    Ok((replicas.into_boxed_slice(), tiers, provider_groups))
}

/// A named middleware's tiers: the provider's current replicas in each declared group,
/// grouped by the declared priorities, highest first.
fn provider_tiers(
    provider_groups: &ProviderGroups<'_>,
    service_id: &str,
    declared: &[ReplicaGroupRule],
) -> Box<[Tier]> {
    let mut by_priority: BTreeMap<Reverse<i32>, Vec<ReplicaIndex>> = BTreeMap::new();
    for group in declared {
        if let Some(members) = provider_groups.get(&(service_id, group.name.as_str())) {
            by_priority
                .entry(Reverse(group.priority))
                .or_default()
                .extend(members);
        }
    }
    into_tiers(by_priority)
}

/// Tiers from replicas by descending priority; a replica in several groups of one tier
/// counts once.
fn into_tiers(by_priority: BTreeMap<Reverse<i32>, Vec<ReplicaIndex>>) -> Box<[Tier]> {
    by_priority
        .into_iter()
        .map(|(Reverse(priority), replicas)| Tier::new(priority, replicas))
        .collect()
}

/// Parses the active key row. An unusable or missing row leaves the snapshot without a
/// key rather than rejecting it, like an unusable managed certificate: the proxy keeps
/// serving admin and logs, and answers `503` on every hop until a usable key loads.
fn compile_signing_key(
    row: Option<&vanguard_postgres::models::signing_keys::Model>,
) -> Option<SigningKey> {
    let Some(row) = row else {
        log::error!(event = "signing.key_missing"; "no active gateway signing key; every request that would be forwarded or call middleware answers 503 until one is stored (run the migrations)");
        return None;
    };
    match SigningKey::from_row(row) {
        Ok(key) => Some(key),
        Err(problem) => {
            log::error!(event = "signing.key_rejected", generation = row.generation, problem:% = problem; "the active gateway signing key is unusable; every request that would be forwarded or call middleware answers 503");
            None
        }
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
