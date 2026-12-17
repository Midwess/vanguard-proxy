# Registering Hero Services with Vanguard

This guide maps each `GatewayService` and `GatewayRoute` field that Hero's Kong client uses (`midwess/hero` at `1eef470`, `src/api_gateway`) to a Vanguard startup registration through `vanguard_sdk::AdminClient::register`. Vanguard has no expression router, regex routes, or gRPC-Web plugin. The table says what to do for each field Vanguard does not support.

TypeScript services (Node.js 20+, Bun, Deno) use `@midwess/vanguard-sdk`, the same contract and version as this crate: see `sdk-ts/README.md`. Its rules and replica documents use the same JSON field names as below.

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

1. Back up the database, then run the migrations and deploy the gateway, every instance. The migrations store each existing service's routes, replica groups, plugins, and limits as version `0.0.0`, make it current, keep routing unchanged (including routes that accept every listener), and generate the gateway signing key. Grant the proxy's and admin's database roles `SELECT` on `signing_keys` (Connection Hello).
2. Then deploy each app with SDK 0.2. Its first registration of a version above `0.0.0` becomes current and replaces the migrated rules, and instances still on `0.0.0` become `outdated`. An app served from a `VanguardListener` before every gateway instance is on the new release closes the connections an old instance opens without a hello.
3. Before that deploy, map `is_public` as below: every public route must list `Listener::ProxyTls`, because a route registered without listeners is internal only.

The gateway image now starts one proxy worker per CPU the container gets (at most 32) instead of one. A container without a CPU quota gets every host CPU, so set `VANGUARD_PROXY_WORKERS` on the gateway service to the cores it should use. `VANGUARD_PROXY_WORKERS=1` keeps the single-core memory footprint, and is the setting for exact per-instance `rate-limiting` limits: with `policy: local` each worker counts on its own, so an instance allows up to `workers × limit` per window, and the gateway logs `plugin.rate_limiting_per_worker` once for each such plugin while more than one worker runs. Hero configures no `rate-limiting` today.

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
    HelloVerifier, NamedMiddleware, ReplicaGroupDefinition, ServiceRules, VanguardListener,
    middleware::callback,
};

let auth = NamedMiddleware {
    // Request headers Vanguard copies into each callback.
    forward_headers: vec!["authorization".into(), "cookie".into()],
    // Served at `/_vanguard/middleware/auth` by the replicas in group `default`.
    ..NamedMiddleware::new("auth", vec![ReplicaGroupDefinition { name: "default".into(), priority: 0 }])
};
let rules = ServiceRules { provided_middleware: vec![auth.clone()], ..rules };
let registration = admin.register("identity", env!("CARGO_PKG_VERSION"), &rules, &replica).await?;
// Checks each connection's hello before any HTTP is read.
let verifier = HelloVerifier::new(&admin, &registration)?;
let app = Router::new()
    .merge(api)
    .nest(&auth.path, callback(&verifier, ServiceBuilder::new().layer(from_fn_with_state(state, authenticate))));
vanguard_sdk::serve(VanguardListener::bind("[::]:8080", verifier).await?, app).await;
```

A callback that did not arrive on a connection whose hello passed, or that names a middleware this service version does not provide, answers `401` before any layer runs, and Vanguard answers the client `502`. A connection meant for another replica or version is closed before its first request. Layers read the connection's hello with `Extension<ConnectionHello>` and the request's metadata with `Extension<GatewayContext>`.

- **Names are global.** A name belongs to the service whose current version provides it. A version of another service that provides the same name is rejected as a whole: its replicas are `conflict` (the reason names the owner) and its current version keeps serving. To move a name, the owner publishes a version without it, then an instance of the new owner's version restarts.
- **The declaration is part of the rules.** Changing a middleware's path, timeout (`timeout_ms`, 1000 by default, at most 600000), forwarded headers (at most 32) or replica groups means raising the provider's version.
- **Callbacks go to the provider's current replicas** in the declared groups, balanced by weight with failover like any upstream request. A connection that fails before anything is sent is retried once on another replica.

A consumer lists the names it wants, in order, in `ServiceRules::middleware` (at most 8). A route inherits that chain unless `RouteDefinition::middleware` replaces it; `Some(vec![])` turns middleware off for the route, for example on a health check. Each middleware runs after the previous one approved, and sees the request headers earlier middleware set. A name no current version provides answers `503`; a failed callback answers `502`, and one that times out `504`. The request is never forwarded then.

**Deployment rule.** Admin and every service behind Vanguard, providers included, must have no public domain and no public port: they are reachable only on the private network or through Vanguard. Vanguard never forwards a client request to a path under `/_vanguard/`, where callbacks are served, but the network still protects the traffic itself, which is plaintext behind Vanguard.

## Connection Hello

Kong sends upstreams nothing that proves where a request came from. Vanguard opens every connection to a replica, for upstream forwards and middleware callbacks alike, with a connection hello: a signed PROXY protocol v2 preamble naming the replica ID, the service version the connection is for, and the connection's own two endpoints, signed once with the gateway key. Serve with `vanguard_sdk::serve`, so an app serves only connections that came from Vanguard and were meant for it:

Axum:

```rust
use axum::{Extension, http::HeaderMap, routing::get};
use vanguard_sdk::{ConnectionHello, HelloVerifier, VanguardListener};

let registration = admin.register("orders", env!("CARGO_PKG_VERSION"), &rules, &replica).await?;
let verifier = HelloVerifier::new(&admin, &registration)?;
let app = Router::new().route("/orders/{id}", get(order));
// Health checks and metrics on another listener: they do not come through Vanguard.
tokio::spawn(axum::serve(health_listener, health));
let listener = VanguardListener::bind("[::]:8080", verifier).await?;
vanguard_sdk::serve(listener, app).await;

async fn order(Extension(hello): Extension<ConnectionHello>, headers: HeaderMap) { /* … */ }
```

tonic (feature `tonic-server`):

```rust
use vanguard_sdk::{ConnectionHello, RequireHelloLayer, VanguardListener};

let listener = VanguardListener::bind("[::]:50051", verifier).await?;
tonic::transport::Server::builder()
    .layer(RequireHelloLayer)
    .add_service(OrdersServer::new(orders))
    .serve_with_incoming(listener.incoming())
    .await?;
// In a handler: request.extensions().get::<ConnectionHello>()
```

- **The listener owns the accept loop.** `VanguardListener` (`bind`, `from_std`, `from_tokio`) reads and verifies every connection's hello on its own task, so a slow or hostile peer never holds up the others, and refuses a connection that fails inside the listener: it writes the refusal (below) and closes it, counted (`refused()`), logged as `sdk.hello_rejected` at most once a second, never handed out. `accept()` yields only `(VerifiedStream, ConnectionHello)`. At most 1,024 connections wait for their hello at once; more are refused at once (reason `overloaded`). `vanguard_sdk::verify_hello(&mut tcp_stream, &verifier)` is the low-level check for an accept loop of your own: it reads exactly the preamble and leaves the stream at the first HTTP byte; on an error it has already written the refusal, so just close the connection.
- **A refusal is explicit.** Before it closes a connection whose hello failed, the SDK writes 16 bytes: `\r\n\r\n\0\r\nREFUSE\n`, format `1`, and the code of the check that failed (`HelloError::refusal()`; `0` io, `1` timeout, `2` not PROXY v2, `3` oversized, `4` malformed, `5` unsupported format, `6` unknown key, `7` bad signature, `8` outside the window, `9` wrong service version, `10` wrong replica, `11` source mismatch, `12` destination mismatch, `13` overloaded). Vanguard retries the request on another replica, and counts the refusal against this replica's health, only when a new connection's first bytes are a refusal; it logs `upstream.hello_refused` with the reason. A connection that closes without one, such as a handler that panics after reading a `POST`, is an ordinary `502`: it is never resent and costs no health, because the request may have been acted on.
- **Every request is validated.** `serve` and `incoming` serve only the listener's connections, and every request on them carries the connection's `ConnectionHello` (keep-alive and HTTP/2 requests alike). `serve` runs the router behind `RequireHello`, which answers `403` to any request without one; add `RequireHelloLayer` to a router or tonic server mounted any other way, so a mistake fails closed.
- **Build the verifier from the startup registration.** It knows the service, the registered version, the replica ID and Vanguard's public keys from the registration response. A hello signed with a key generation newer than any it knows makes it fetch `GET /signing-keys`; hellos that arrive during the fetch wait for it, so a rotation costs one fetch. An older or retired generation is never fetched, and a generation a fetch did not bring (any peer can name one) is not fetched again for 30 s, without delaying a real rotation. An instance that serves two services on one listener (a consumer and a middleware provider, say) adds the second with `verifier.with_registration(&other)`.
- **What a connection must carry.** Before any HTTP: a PROXY v2 header (at most 1,024 bytes, within 3 s by default, `with_timeout` to change it) whose one `0xE0` TLV names a known key generation, this replica ID and one of the registered `service@version`s, whose source is the TCP peer and whose destination is the address the connection arrived at, signed within 30 s of the app's clock, with a signature that verifies. Anything else gets the refusal and no HTTP answer, and is logged as `sdk.hello_rejected` (a wrong service version or replica at error level, a peer that closed without sending anything at debug, the rest at warn).
- **Serve health checks on another listener.** Railway health checks, metrics scrapers and anything else that does not come through Vanguard cannot send a hello. For TLS replicas (`https`, `grpcs`) the hello comes before the TLS ClientHello: take the listener's `VerifiedStream::into_inner()` and run the TLS handshake on it.
- **Per-request facts are headers Vanguard sets.** Every forward carries `vanguard-client-ip` (the client IP Vanguard resolved), `vanguard-request-id` (its `request_id`; log it to join app logs with the gateway's), `vanguard-route` (the route name) and `vanguard-listener` (`proxy` or `proxy_tls`). Vanguard removes every `vanguard-*` header a client sends before anything else runs, a plugin's value is replaced, and an approval may not set or remove one, so on a verified connection these are Vanguard's.
- **Trust identity headers by route.** Rules are immutable per version, and `vanguard-route` names the route under the version the connection's hello names, so the app knows which middleware chain ran. A header such as `x-user-id` that the route's chain sets is Vanguard's (`set` replaces every client value, and a client cannot remove it through `Connection`); on a route whose chain does not set it, it is client input.
- **What it does not cover.** Nothing is encrypted, and requests are not signed one by one: an attacker on the private network path who can both read and inject packets can change or add requests on a verified connection. Run TLS to the replica (`https`, `grpcs`) where that matters. The deployment rule still applies.
- **Address translation.** The hello names the addresses Vanguard's socket saw. A NAT or port mapping between Vanguard and the app (Docker published ports, a sidecar proxy) makes the source or destination differ from what the app sees, and every connection is refused. Railway's private network connects replicas directly.

Roll out in this order: run the migrations, roll every Vanguard instance, then deploy apps on SDK 0.2 served from a `VanguardListener`.

## Client Addresses

Kong set `X-Forwarded-For` (appending its peer) and `X-Real-IP` on every upstream request. Vanguard sets neither, and changes no forwarding header: an app receives `X-Forwarded-For`, `X-Real-IP` and `Forwarded` exactly as the client and any balancer sent them, so their values are client-controlled. Hero reads none of them today; keep it that way.

The client IP to trust is the one Vanguard determined: the TCP peer, or, when the peer is a balancer listed in the gateway's `VANGUARD_TRUSTED_IPS`, the client address that balancer forwarded. A middleware callback carries it as `client_ip`, and every forward as `vanguard-client-ip`, which Vanguard sets after removing any value a client sent: read it from that header on a connection a `VanguardListener` verified, never from a forwarding header.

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

