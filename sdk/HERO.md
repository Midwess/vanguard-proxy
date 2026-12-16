# Registering Hero Services with Vanguard

This guide maps each `GatewayService` and `GatewayRoute` field that Hero's Kong client uses (`midwess/hero` at `1eef470`, `src/api_gateway`) to a Vanguard startup registration through `vanguard_sdk::AdminClient::register`. Vanguard has no expression router, regex routes, or gRPC-Web plugin. The table says what to do for each field Vanguard does not support.

## Model

Kong attaches the upstream URL to the service, and Hero reconciles the service, its plugins, and its routes on every start, so the last instance to start wins. Vanguard versions the rules instead. Each instance makes one startup registration per service with `AdminClient::register`: the service version, the version's complete rules (`ServiceRules`: routes with their replica groups and route plugins, service plugins, and upstream limits), and the instance's replica (destination, weight, and replica groups by name). Vanguard stores the rules of a version the first time it sees them and never changes them. It serves the rules of the current version, the newest version that has a replica with matching rules, and sends new requests only to that version's replicas.

Each route forwards to the replicas in its replica groups, so give every route a group, then list the group names the replica serves in `ReplicaDefinition::groups`. A replica joins the group of that name on every route that declares it.

Each app instance builds one `AdminClient` with its replica ID: 1 to 128 characters of `[A-Za-z0-9._:-]`, other than `.` and `..`. On Railway, use `RAILWAY_REPLICA_ID`; elsewhere a pod name or a ULID generated at startup works. The client registers the instance under that ID in every service, so one instance has one ID everywhere, and it sends the ID as `Vanguard-Replica-Id` on every admin request:

```rust
use serde_json::json;
use vanguard_sdk::{
    AdminClient, Listener, PluginDefinition, ReplicaDefinition, ReplicaDestination,
    ReplicaGroupDefinition, ReplicaStatus, RouteDefinition, ServiceRules,
};

let replica_id = std::env::var("RAILWAY_REPLICA_ID")?;
// Fails with `Error::InvalidReplicaId` before sending anything if the ID is not usable.
let admin = AdminClient::new("http://vanguard-admin:8001", &replica_id)?;
let rules = ServiceRules {
    routes: vec![RouteDefinition {
        name: "orders-grpc".into(),
        path_prefix: Some("/orders.v1.Orders/".into()),
        // Hero's default, `is_public = true`. Without listeners a route is internal only.
        listeners: vec![Listener::Proxy, Listener::ProxyTls],
        replica_groups: vec![ReplicaGroupDefinition { name: "default".into(), priority: 0 }],
        ..RouteDefinition::default()
    }],
    // Hero's `enable_cors`.
    plugins: vec![PluginDefinition::new("cors", json!({"origins": ["https://app.example"]}))],
    retries: Some(5),
    ..ServiceRules::default()
};
// At every start, once per service: `PUT /services/orders/replicas/{replica_id}`.
let registration = admin
    .register(
        "orders",
        // Written in the app's binary crate, so it is the app's version.
        env!("CARGO_PKG_VERSION"),
        &rules,
        &ReplicaDefinition {
            destination: ReplicaDestination::url("grpc://orders:50051/"),
            weight: 1,
            groups: vec!["default".into()],
        },
    )
    .await?;
if registration.status != ReplicaStatus::Current {
    // Registered, but this replica receives no new requests; `register` logged why.
}
```

`examples/register.rs` in this crate is a runnable version.

## Service Versions

- **Pass the version on every registration.** Use `env!("CARGO_PKG_VERSION")` written in the app's binary crate, or any SemVer 2.0.0 version. Build metadata (`+…`) is ignored. A version that is not SemVer fails with `Error::InvalidVersion` before anything is sent. One process that registers two services can version them independently.
- **Raise the version whenever the rules change.** The rules of a version are fixed when it is first registered. A build whose rules differ from the rules stored for its version is registered as `conflict` and receives no requests; when a rollout replaces every replica that way, the service answers `503`. Raising the version for code-only changes is optional, and stops new requests going to the old build.
- **Statuses.** `register` returns a `Registration` for every status and never fails because of one:

  | Status | Meaning | Logged |
  |---|---|---|
  | `Current` | Runs the current version with its stored rules. Receives new requests. | `info` |
  | `Outdated` | Runs a lower version than the current one, for example an old instance restarting during a rollout. Receives no new requests; its version's rules are not served. | `warn`, naming the current version |
  | `Conflict` | Its rules differ from the rules stored for its version, or its version was rejected or withdrawn. Receives no requests. | `error`, with the reason and "Raise the service version whenever the rules change" |

  Logs go through the `log` facade; a `tracing` subscriber receives them through `tracing-log`. An app can also act on `Registration::status`, for example by failing its readiness probe on `Conflict`.
- **The current version only moves forward on its own.** An old instance that restarts never brings its rules back. To undo a bad release, an operator calls `PUT /services/{service}/current-version` with `{"version": "…"}` on the admin API; every stored version above it is withdrawn, and the next higher version registered later advances again. `GET /services/{service}/versions` and `GET /services/{service}/versions/{version}` show the stored versions and rules.
- **Rejected versions.** A route whose `caller_group_id` names a caller group that does not exist rejects the whole version: its replicas are `conflict` and the current version keeps serving. Create the caller group, then restart an instance of that version.

## Rollout From SDK 0.1

The gateway and `vanguard-sdk` 0.2 are released together; SDK 0.1 clients are not supported by the new admin API.

1. Back up the database, then run the migrations and deploy the gateway, every instance. The migrations store each existing service's routes, replica groups, plugins, and limits as version `0.0.0`, make it current, keep routing unchanged (including routes that accept every listener), and generate the gateway signing key. Grant the proxy's and admin's database roles `SELECT` on `signing_keys` (Gateway Signing).
2. Then deploy each app with SDK 0.2. Its first registration of a version above `0.0.0` becomes current and replaces the migrated rules, and instances still on `0.0.0` become `outdated`. An app that verifies gateway signatures before every gateway instance is on the new release refuses the requests an old instance sends unsigned (`401`).
3. Before that deploy, map `is_public` as below: every public route must list `Listener::ProxyTls`, because a route registered without listeners is internal only.

The gateway image now starts one proxy worker per CPU the container gets (at most 32) instead of one. A container without a CPU quota gets every host CPU, so set `VANGUARD_PROXY_WORKERS` on the gateway service to the cores it should use. `VANGUARD_PROXY_WORKERS=1` keeps the single-core memory footprint, and is the setting for exact per-instance `rate-limiting` limits: with `policy: local` each worker counts on its own, so an instance allows up to `workers × limit` per window. Hero configures no `rate-limiting` today.

## `GatewayService`

| Hero field | Vanguard |
|---|---|
| `name` | The service name passed to `register` and every other call. |
| `url` | The replica: `ReplicaDefinition { destination: ReplicaDestination::url(url), weight, groups }` in `register`, registered under the client's replica ID. `groups` names the replica groups the replica serves; each must be declared by a route or a provided middleware. `http`, `https`, `grpc`, and `grpcs` URLs are supported. To dial the registering host's own address instead, use `ReplicaDestination::DetectIp { port, protocol }`. |
| `routes` | `ServiceRules::routes`, the complete list (see below). |
| `retries` | `ServiceRules::retries` (Kong's default, 5, when `None`). Vanguard retries connection attempts only, never a request that was sent. |
| `connect_timeout`, `write_timeout`, `read_timeout` | `connect_timeout_ms`, `write_timeout_ms`, `read_timeout_ms` (default 60000). |
| `enable_cors` | A `cors` plugin in `ServiceRules::plugins`: `PluginDefinition::new("cors", config)` with the same configuration Hero sends to Kong (`origins`, `methods`, `headers`, `credentials`, …). Vanguard's `cors` plugin follows Kong 3.9.5. Leaving it out of a version's rules removes it. |
| `request_headers` | A `request-transformer` plugin in `ServiceRules::plugins`: `PluginDefinition::new("request-transformer", json!({"add": {"headers": ["name:value", …]}}))`, the same configuration Hero sends to Kong. |

## `GatewayRoute`

| Hero field | Vanguard |
|---|---|
| `name` | `RouteDefinition::name`. Give each route `replica_groups`, and route-only plugins in `plugins`. |
| `paths` built with `GatewayRouteExpression::start_with(p)` | `path_prefix: Some(p)`. |
| `paths` built with `proto_namespace(ns)` | `path_prefix: Some(format!("/{ns}"))`. |
| `paths` built with `proto_namespace_capture(prefix, ns)` and `strip_path = true` | `path_prefix: Some(format!("/{prefix}/{ns}/"))` with `strip_prefix: Some(format!("/{prefix}"))`. Like Kong, only the part before the capture is removed. |
| `paths` built with `exact_or_subpath(p)` | `path_prefix: Some(p)`. Vanguard prefixes are literal, so the route also matches `p` followed by other characters (`/ordersX`); give it a lower `priority` than sibling routes if that matters. |
| several `paths` | One route per path, each with its own name. A route has one prefix. |
| other regular expressions in `paths` | Not supported. Express them as literal prefixes. |
| `hosts` | `host` (exact). Several hosts need one route per host. |
| `host_regex` | Not supported; register the exact hosts. |
| `priority` | `priority`. Higher wins; ties go to the route ID. |
| `methods` | `methods`. |
| `headers` | `headers`, with exact values. A request matches when each listed header has one of its values. |
| `strip_path` | `strip_path` (removes `path_prefix`; see `strip_prefix` above for captures). |
| `preserve_host` | `preserve_host`. |
| `is_public = false` | `listeners: vec![Listener::Proxy]`, or an empty list, the default: the internal cleartext listener (`8000`) only. Hero adds `net.dst.port == 8000` to the Kong expression for the same effect. |
| `is_public = true` (Hero's default) | `listeners: vec![Listener::Proxy, Listener::ProxyTls]`. A route registered without listeners is internal only, so every public route must list `ProxyTls` (`8443`). |
| `protocols` | Vanguard chooses the protocol from the request itself: HTTP/1.1 and HTTP/2 on both listeners, TLS on `8443`. `["https", "grpcs"]` corresponds to `listeners: vec![Listener::ProxyTls]`. |
| `enable_grpc_web` | Not supported: Vanguard has no gRPC-Web plugin. |
| `request_buffering`, `response_buffering` | Not needed: Vanguard always streams request and response bodies. |

## Graceful Shutdown

Hero leaves its Kong registration in place when an instance stops. With Vanguard, call `deregister()` while shutting down, after the instance stops accepting requests. It removes the instance's replica from every service in one change, so proxies stop sending it requests:

```rust
// `true` when registrations were removed, `false` when none were left.
admin.deregister().await?;
```

An instance that crashes keeps its registrations. An operator lists them with `GET /replicas/{replica_id}` on the admin API and removes them with `DELETE /replicas/{replica_id}`.

## Middleware

Hero has no counterpart for Vanguard's named middleware. A service that protects others with Axum middleware, such as authentication, becomes a middleware provider: it declares the middleware in its own rules and serves its callbacks. Services that want it list its name.

A provider declares each named middleware in `ServiceRules::provided_middleware` and mounts `vanguard_sdk::middleware::callback` at the declared path on its normal private listener:

```rust
use axum::{Router, middleware::from_fn_with_state};
use tower::ServiceBuilder;
use vanguard_sdk::{
    GatewayVerifier, NamedMiddleware, ReplicaGroupDefinition, ServiceRules, middleware::callback,
};

let auth = NamedMiddleware {
    // Request headers Vanguard copies into each callback.
    forward_headers: vec!["authorization".into(), "cookie".into()],
    // Served at `/_vanguard/middleware/auth` by the replicas in group `default`.
    ..NamedMiddleware::new("auth", vec![ReplicaGroupDefinition { name: "default".into(), priority: 0 }])
};
let rules = ServiceRules { provided_middleware: vec![auth.clone()], ..rules };
let registration = admin.register("identity", env!("CARGO_PKG_VERSION"), &rules, &replica).await?;
// Checks every callback's gateway signature, body included, before any layer runs.
let verifier = GatewayVerifier::new(&admin, &registration)?;
let app = Router::new()
    .merge(api)
    .nest(&auth.path, callback(&verifier, ServiceBuilder::new().layer(from_fn_with_state(state, authenticate))));
```

A callback whose signature does not name a middleware this service provides, or that was meant for another replica or version, answers `401` before any layer runs, and Vanguard answers the client `502`. Layers can read the verified signature with `Extension<VerifiedGatewayRequest>`.

- **Names are global.** A name belongs to the service whose current version provides it. A version of another service that provides the same name is rejected as a whole: its replicas are `conflict` (the reason names the owner) and its current version keeps serving. To move a name, the owner publishes a version without it, then an instance of the new owner's version restarts.
- **The declaration is part of the rules.** Changing a middleware's path, timeout (`timeout_ms`, 1000 by default, at most 600000), forwarded headers (at most 32) or replica groups means raising the provider's version.
- **Callbacks go to the provider's current replicas** in the declared groups, balanced by weight with failover like any upstream request. A connection that fails before anything is sent is retried once on another replica.

A consumer lists the names it wants, in order, in `ServiceRules::middleware` (at most 8). A route inherits that chain unless `RouteDefinition::middleware` replaces it; `Some(vec![])` turns middleware off for the route, for example on a health check. Each middleware runs after the previous one approved, and sees the request headers earlier middleware set. A name no current version provides answers `503`; a failed callback answers `502`, and one that times out `504`. The request is never forwarded then.

**Deployment rule.** Admin and every service behind Vanguard, providers included, must have no public domain and no public port: they are reachable only on the private network or through Vanguard. Vanguard never forwards a client request to a path under `/_vanguard/`, where callbacks are served, but the network still protects the traffic itself, which is plaintext behind Vanguard.

## Gateway Signing

Kong sends upstreams nothing that proves where a request came from. Vanguard signs every request it sends, each upstream forward and each middleware callback, with one gateway key, in one `Vanguard-Signature` header. Verify it, so an app serves only requests that came through Vanguard after every check passed:

```rust
use std::num::NonZeroUsize;
use axum::{Extension, routing::get};
use vanguard_sdk::{GatewayVerifier, VerifiedGatewayRequest};

let registration = admin.register("orders", env!("CARGO_PKG_VERSION"), &rules, &replica).await?;
let verifier = GatewayVerifier::new(&admin, &registration)?;
let app = Router::new()
    .route("/orders/{id}", get(order))
    .layer(verifier.layer())
    // Outside the layer: callers that do not come through Vanguard.
    .route("/healthz", get(|| async { "ok" }));

async fn order(Extension(verified): Extension<VerifiedGatewayRequest>, headers: HeaderMap) { /* … */ }
```

- **Build the verifier from the startup registration.** It knows the service, the registered version, the replica ID, the middleware the service provides, and Vanguard's public keys from the registration response. A request signed with a key generation it does not know makes it fetch `GET /signing-keys` once (at most every 30 s per verifier).
- **Install the layer only on routes Vanguard serves.** Health checks, metrics and anything else called directly would get `401`; route them outside the layer, as above. Verify in the first app after Vanguard: a proxy in between that changes the authority or path breaks every signature.
- **Trust identity headers only when middleware set them.** `VerifiedGatewayRequest::is_signed_header(&name)` is true for every header the chain set, such as `x-user-id`; their values are signed. Any other header is client input, even with a valid signature. Read the client IP from `verified.client_ip`, the route from `verified.route()`.
- **Log `verified.request_id`.** It is Vanguard's `request_id`, so app logs join the gateway's. A refused request is logged by the SDK with its reason, request ID and hop, never the header; `WrongService` (signed for another version of the service, normally a request routed under the old version during a deploy) at error level, the rest at warn.
- **Keep clocks in sync.** A signature is accepted from 5 s before its signing time until 35 s after it, so the app's and the gateway's clocks need NTP; the error names both times.
- **Replays.** Without more, a captured request can be replayed to the same replica within 35 s. `verifier.with_replay_cache(NonZeroUsize::new(capacity).unwrap())` refuses a second use of a signature. Size it as the replica's peak requests per second times 40; a full cache refuses new requests rather than forgetting entries.
- **What is not signed:** request bodies of upstream forwards (they stream), responses and trailers, and client headers middleware did not set. Signing is not encryption: the deployment rule still applies.

Roll out in this order: run the migrations, roll every Vanguard instance, then deploy apps on SDK 0.2 with the verifier.

## Client Addresses

Kong set `X-Forwarded-For` (appending its peer) and `X-Real-IP` on every upstream request. Vanguard sets neither, and changes no forwarding header: an app receives `X-Forwarded-For`, `X-Real-IP` and `Forwarded` exactly as the client and any balancer sent them, so their values are client-controlled. Hero reads none of them today; keep it that way.

The client IP to trust is the one Vanguard determined: the TCP peer, or, when the peer is a balancer listed in the gateway's `VANGUARD_TRUSTED_IPS`, the client address that balancer forwarded. A middleware callback carries it as `client_ip`, and with gateway signing (part of this release) every request and callback carries it as `c=` in the gateway signature: read it from the verified `Vanguard-Signature`, never from a header.

## Reaching the Gateway

Hero calls one Kong URL. On Railway, reach Vanguard through the proxy directory instead, so calls stay in the caller's region and skip stopped instances:

```rust
use vanguard_sdk::{DirectoryOptions, GatewayHttp, ProxyDirectory};

// Region from RAILWAY_REPLICA_REGION; optional VANGUARD_REGION_ORDER and VANGUARD_PROXY_FALLBACK.
let directory = ProxyDirectory::new("http://vanguard-admin.railway.internal:8001", DirectoryOptions::from_env())?;
let gateway = GatewayHttp::new(directory.clone());
let response = gateway.send(request).await?; // http::Request<Bytes>, path and Host kept
```

For gRPC, enable the `tonic` feature and replace `GrpcGatewayChannel` with `GatewayChannel::new(directory)`. Call `channel().await?` for each RPC, as Hero calls `connect()` today; that call also refreshes the instance list when it is due.

