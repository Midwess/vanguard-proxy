# Registering Hero Services with Vanguard

This guide maps each `GatewayService` and `GatewayRoute` field that Hero's Kong client uses (`midwess/hero` at `1eef470`, `src/api_gateway`) to a Vanguard registration through `vanguard_sdk::AdminClient`. Vanguard has no expression router, regex routes, or gRPC-Web plugin. The table says what to do for each field Vanguard does not support.

## Model

Kong attaches the upstream URL to the service. Vanguard keeps the service and its routes in one definition (`put_service`), and registers replicas separately (`put_replica`). Each route forwards to the replicas in its replica groups, so give every route a group, then register the replica in the groups of the routes it serves.

Each app instance builds one `AdminClient` with its replica ID: 1 to 128 characters of `[A-Za-z0-9._:-]`, other than `.` and `..`. On Railway, use `RAILWAY_REPLICA_ID`; elsewhere a pod name or a ULID generated at startup works. The client registers the instance under that ID in every service, so one instance has one ID everywhere, and it sends the ID as `Vanguard-Replica-Id` on every admin request:

```rust
use vanguard_sdk::{
    AdminClient, ReplicaDefinition, ReplicaDestination, ReplicaGroupDefinition, RouteDefinition,
    ServiceDefinition,
};

let replica_id = std::env::var("RAILWAY_REPLICA_ID")?;
// Fails with `Error::InvalidReplicaId` before sending anything if the ID is not usable.
let admin = AdminClient::new("http://vanguard-admin:8001", &replica_id)?;
let service = admin
    .put_service(
        "orders",
        &ServiceDefinition {
            routes: vec![RouteDefinition {
                name: "orders-grpc".into(),
                path_prefix: Some("/orders.v1.Orders/".into()),
                replica_groups: Some(vec![ReplicaGroupDefinition { name: "default".into(), priority: 0 }]),
                ..RouteDefinition::default()
            }],
            retries: Some(5),
            ..ServiceDefinition::default()
        },
    )
    .await?;
let group = service.group_id("orders-grpc", "default").expect("registered").to_owned();
// Registered as `PUT /services/orders/replicas/{replica_id}`.
admin
    .put_replica(
        "orders",
        &ReplicaDefinition {
            destination: ReplicaDestination::url("grpc://orders:50051/"),
            weight: 1,
            group_ids: vec![group],
        },
    )
    .await?;
```

`put_service` is idempotent. Repeating it with the same names keeps route and group IDs and replica memberships. It also replaces the complete route list, as Hero's reconciliation does.

## `GatewayService`

| Hero field | Vanguard |
|---|---|
| `name` | The service name passed to `put_service` and every other call. |
| `url` | A replica: `ReplicaDestination::url(url)` in `put_replica`, registered under the client's replica ID with the IDs of the groups that serve the routes. `http`, `https`, `grpc`, and `grpcs` URLs are supported. To dial the registering host's own address instead, use `ReplicaDestination::DetectIp { port, protocol }`. |
| `routes` | `ServiceDefinition::routes`, the complete list (see below). |
| `retries` | `ServiceDefinition::retries` (Kong's default, 5, when `None`). Vanguard retries connection attempts only, never a request that was sent. |
| `connect_timeout`, `write_timeout`, `read_timeout` | `connect_timeout_ms`, `write_timeout_ms`, `read_timeout_ms` (default 60000). |
| `enable_cors` | `add_plugin(service, None, &PluginDefinition::new("cors", config))` with the same configuration Hero sends to Kong (`origins`, `methods`, `headers`, `credentials`, …). Vanguard's `cors` plugin follows Kong 3.9.5. |
| `request_headers` | `add_plugin(service, None, &PluginDefinition::new("request-transformer", json!({"add": {"headers": ["name:value", …]}})))`, the same configuration Hero sends to Kong. |

## `GatewayRoute`

| Hero field | Vanguard |
|---|---|
| `name` | `RouteDefinition::name`. |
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
| `is_public = false` | `listeners: vec![Listener::Proxy]`, the cleartext listener only. Hero adds `net.dst.port == 8000` to the Kong expression for the same effect. |
| `is_public = true` | `listeners: vec![]` (every listener), or `vec![Listener::ProxyTls]` for HTTPS only. |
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

Hero has no counterpart for Vanguard's service middleware. To protect a service with Axum middleware, register a binding with `AdminClient::put_middleware` and serve `vanguard_sdk::middleware::callback` at its `callback_url` on a private listener (see the `middleware` module documentation). Supply `signing_secret` when several instances of the middleware service share the callback URL. Otherwise keep the secret from the response that created the binding.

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

