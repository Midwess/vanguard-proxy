use super::{
    AdminState, Error, Page, Result, id, name, plugins, replica_groups, rules, select_name_or_id,
    services, unique,
};
use actix_web::{
    HttpRequest, HttpResponse,
    http::{
        Method,
        header::{HeaderName, HeaderValue},
        uri::Authority,
    },
    web,
};
use sea_orm::{
    ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QueryOrder, Set, sea_query::OnConflict,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use vanguard_postgres::{
    models::{replica_groups as groups, routes},
    new_id,
    service_rules::RouteRule,
};

// Routes are part of a service version's rules; only their reads remain here.
pub(super) fn configure(config: &mut web::ServiceConfig) {
    config
        .service(web::resource("/services/{service}/routes").route(web::get().to(list)))
        .service(web::resource("/services/{service}/routes/{route}").route(web::get().to(get)));
}

/// A route in a startup registration's rules.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RouteInput {
    pub(super) name: String,
    #[serde(default)]
    priority: i32,
    host: Option<String>,
    path_prefix: Option<String>,
    #[serde(default)]
    methods: Vec<String>,
    #[serde(default)]
    headers: BTreeMap<String, Vec<String>>,
    caller_group_id: Option<String>,
    /// The route's complete replica group list.
    #[serde(default)]
    replica_groups: Vec<replica_groups::NamedGroup>,
    /// Route plugins, which replace service plugins of the same name on this route.
    #[serde(default)]
    plugins: Vec<plugins::PluginInput>,
    /// Remove the matched `path_prefix` before forwarding.
    #[serde(default)]
    strip_path: bool,
    /// Forward the client's `Host` instead of the replica's authority.
    #[serde(default)]
    preserve_host: bool,
    /// Listeners the route accepts. Omitted means the internal listener only
    /// (`["proxy"]`); a public route lists `proxy_tls`. Never empty.
    listeners: Option<Vec<String>>,
    /// A leading part of `path_prefix` to remove instead of all of it (Kong strips the part
    /// of a regex path before its capture group).
    strip_prefix: Option<String>,
    /// The route's own middleware chain. Absent or `null` inherits the service chain; `[]`
    /// turns middleware off; a list replaces the service chain.
    #[serde(default)]
    middleware: Option<Vec<String>>,
}

/// Listener names a route can be restricted to.
const LISTENERS: [&str; 2] = ["proxy", "proxy_tls"];
/// The listeners of a route that names none: the internal, cleartext listener.
const DEFAULT_LISTENERS: [&str; 1] = ["proxy"];

impl RouteInput {
    fn validate(&self) -> Result<()> {
        name(&self.name)?;
        if let Some(host) = &self.host {
            host.parse::<Authority>()
                .map_err(|_| Error::BadRequest("invalid route host"))?;
            if host.contains('@') {
                return Err(Error::BadRequest("invalid route host"));
            }
        }
        if let Some(path) = &self.path_prefix
            && (!path.starts_with('/')
                || path.contains(['?', '#'])
                || path.bytes().any(|b| b.is_ascii_control() || b == b' '))
        {
            return Err(Error::BadRequest(
                "path_prefix must be an absolute path without a query or fragment",
            ));
        }
        if let Some(path) = &self.path_prefix {
            unreserved_prefix(path)?;
        }
        for method in &self.methods {
            Method::from_bytes(method.as_bytes())
                .map_err(|_| Error::BadRequest("invalid route method"))?;
        }
        let mut header_names = HashSet::new();
        for (header, values) in &self.headers {
            HeaderName::from_bytes(header.as_bytes())
                .map_err(|_| Error::BadRequest("invalid matching header name"))?;
            if !header_names.insert(header.to_ascii_lowercase()) {
                return Err(Error::BadRequest(
                    "matching header names must differ in more than case",
                ));
            }
            if values.is_empty() {
                return Err(Error::BadRequest(
                    "matching headers must have at least one value",
                ));
            }
            for value in values {
                HeaderValue::from_str(value)
                    .map_err(|_| Error::BadRequest("invalid matching header value"))?;
            }
        }
        if let Some(group) = &self.caller_group_id {
            id(group)?;
        }
        if let Some(listeners) = &self.listeners {
            if listeners.is_empty() {
                return Err(Error::BadRequest(
                    "listeners must not be empty; omit it for the internal listener",
                ));
            }
            if listeners
                .iter()
                .any(|listener| !LISTENERS.contains(&listener.as_str()))
            {
                return Err(Error::BadRequest("listeners must be proxy or proxy_tls"));
            }
            unique(listeners.iter(), "duplicate listener")?;
        }
        if let Some(strip) = &self.strip_prefix {
            if self.strip_path {
                return Err(Error::BadRequest(
                    "use either strip_path or strip_prefix, not both",
                ));
            }
            let covered = self
                .path_prefix
                .as_deref()
                .is_some_and(|prefix| prefix.starts_with(strip.as_str()));
            if !strip.starts_with('/') || strip.len() < 2 || !covered {
                return Err(Error::BadRequest(
                    "strip_prefix must be a leading part of path_prefix",
                ));
            }
        }
        if let Some(chain) = &self.middleware {
            rules::middleware_chain(chain)?;
        }
        replica_groups::validate_list(&self.replica_groups)
    }

    /// Validates the route and applies its defaults, including the `["proxy"]` listener
    /// default, before the rules are normalized and hashed.
    pub(super) fn into_rule(self) -> Result<RouteRule> {
        self.validate()?;
        Ok(RouteRule {
            name: self.name,
            priority: self.priority,
            host: self.host,
            path_prefix: self.path_prefix,
            methods: self.methods,
            headers: self.headers,
            caller_group_id: self.caller_group_id,
            strip_path: self.strip_path,
            strip_prefix: self.strip_prefix,
            preserve_host: self.preserve_host,
            listeners: self
                .listeners
                .unwrap_or_else(|| DEFAULT_LISTENERS.map(str::to_owned).to_vec()),
            replica_groups: self
                .replica_groups
                .into_iter()
                .map(replica_groups::NamedGroup::into_rule)
                .collect(),
            plugins: plugins::rules(self.plugins)?,
            middleware: self.middleware,
        })
    }
}

/// Refuses a `path_prefix` under the reserved path, where services serve Vanguard's own
/// middleware callbacks. The comparison is literal: the proxy refuses encoded and
/// normalized spellings of the final path per request.
fn unreserved_prefix(path_prefix: &str) -> Result<()> {
    if path_prefix.starts_with("/_vanguard") {
        return Err(Error::BadRequest(
            "path_prefix must not start with /_vanguard, which Vanguard reserves",
        ));
    }
    Ok(())
}

fn query(service_id: &str) -> sea_orm::Select<routes::Entity> {
    routes::Entity::find().filter(routes::Column::ServiceId.eq(service_id))
}

pub(super) async fn find(
    db: &impl ConnectionTrait,
    service_id: &str,
    name: &str,
) -> Result<routes::Model> {
    query(service_id)
        .filter(select_name_or_id(
            name,
            routes::Column::Name,
            routes::Column::Id,
        ))
        .one(db)
        .await?
        .ok_or(Error::NotFound("route"))
}

/// Makes the service's routes and their replica groups exactly `desired`, upserting by
/// name so kept routes and groups keep their IDs. Removed routes take their groups, route
/// plugins and memberships with them. Returns each route's ID by name.
pub(super) async fn replace(
    db: &impl ConnectionTrait,
    service_id: &str,
    desired: &[RouteRule],
) -> Result<HashMap<String, String>> {
    let names = desired
        .iter()
        .map(|route| route.name.as_str())
        .collect::<Vec<_>>();
    let mut removed =
        routes::Entity::delete_many().filter(routes::Column::ServiceId.eq(service_id));
    if !names.is_empty() {
        removed = removed.filter(routes::Column::Name.is_not_in(names));
    }
    removed.exec(db).await?;
    let mut ids = HashMap::with_capacity(desired.len());
    for rule in desired {
        let route = upsert(db, service_id, rule).await?;
        replica_groups::replace(db, &route, &rule.replica_groups).await?;
        ids.insert(route.name, route.id);
    }
    Ok(ids)
}

async fn upsert(
    db: &impl ConnectionTrait,
    service_id: &str,
    rule: &RouteRule,
) -> Result<routes::Model> {
    use routes::Column;
    Ok(routes::Entity::insert(routes::ActiveModel {
        id: Set(new_id()),
        service_id: Set(service_id.to_owned()),
        name: Set(rule.name.clone()),
        priority: Set(rule.priority),
        host: Set(rule.host.clone()),
        path_prefix: Set(rule.path_prefix.clone()),
        methods: Set(rule.methods.clone()),
        headers: Set(json!(rule.headers)),
        caller_group_id: Set(rule.caller_group_id.clone()),
        strip_path: Set(rule.strip_path),
        preserve_host: Set(rule.preserve_host),
        listeners: Set(rule.listeners.clone()),
        strip_prefix: Set(rule.strip_prefix.clone()),
    })
    .on_conflict(
        OnConflict::columns([Column::ServiceId, Column::Name])
            .update_columns([
                Column::Priority,
                Column::Host,
                Column::PathPrefix,
                Column::Methods,
                Column::Headers,
                Column::CallerGroupId,
                Column::StripPath,
                Column::PreserveHost,
                Column::Listeners,
                Column::StripPrefix,
            ])
            .to_owned(),
    )
    .exec_with_returning(db)
    .await?)
}

pub(super) async fn all(db: &impl ConnectionTrait, service_id: &str) -> Result<Vec<Value>> {
    let routes = query(service_id)
        .order_by_asc(routes::Column::Name)
        .all(db)
        .await?;
    let groups = groups::Entity::find()
        .filter(groups::Column::ServiceId.eq(service_id))
        .order_by_asc(groups::Column::Name)
        .all(db)
        .await?;
    let mut by_route = HashMap::<_, Vec<_>>::new();
    for group in groups {
        by_route
            .entry(group.route_id.clone())
            .or_default()
            .push(replica_groups::view(group));
    }
    Ok(routes
        .into_iter()
        .map(|route| {
            let groups = by_route.remove(&route.id).unwrap_or_default();
            view(route, groups)
        })
        .collect())
}

fn view(route: routes::Model, replica_groups: Vec<Value>) -> Value {
    json!({"id": route.id, "name": route.name, "priority": route.priority, "host": route.host,
        "path_prefix": route.path_prefix, "methods": route.methods, "headers": route.headers,
        "caller_group_id": route.caller_group_id, "strip_path": route.strip_path,
        "preserve_host": route.preserve_host, "listeners": route.listeners,
        "strip_prefix": route.strip_prefix, "replica_groups": replica_groups})
}

async fn list(
    state: web::Data<AdminState>,
    path: web::Path<String>,
    req: HttpRequest,
    page: web::Query<Page>,
) -> Result<HttpResponse> {
    let service = services::find(&state.db, &path).await?;
    let models = page
        .apply(query(&service.id), routes::Column::Name)?
        .all(&state.db)
        .await?;
    Ok(page.response(&req, models, |row| &row.name, fields))
}

fn fields(route: routes::Model) -> Value {
    json!({"id":route.id,"name":route.name,"host":route.host,"path_prefix":route.path_prefix,
        "priority":route.priority,"methods":route.methods,"headers":route.headers,"caller_group_id":route.caller_group_id,
        "strip_path":route.strip_path,"preserve_host":route.preserve_host,"listeners":route.listeners,
        "strip_prefix":route.strip_prefix})
}

async fn get(
    state: web::Data<AdminState>,
    path: web::Path<(String, String)>,
) -> Result<HttpResponse> {
    let (service, route) = path.into_inner();
    let tx = state.snapshot().await?;
    let service = services::find(&tx, &service).await?;
    let route = find(&tx, &service.id, &route).await?;
    let groups = replica_groups::for_route(&tx, &route).await?;
    tx.commit().await?;
    Ok(HttpResponse::Ok().json(view(route, groups)))
}
