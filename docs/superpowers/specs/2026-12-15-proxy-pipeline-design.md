# Proxy Pipeline and Plugin Skeleton Design

Status: approved in design review on 2026-12-15. This is sub-project 1 of the full proxy.

## Context

Vanguard currently matches routes and answers `404` or `503`. The full proxy needs built-in plugins, upstream forwarding, middleware callbacks, TLS, and request logging. This spec defines the structure those pieces plug into: the request phases, the plugin contract, plugin storage, and how a request moves between Hyper and the SEC orchestrator.

The full proxy is split into sub-projects, each with its own spec and plan:

1. **Pipeline skeleton** (this spec): phases, per-request components, plugin contract, plugin storage and admin API, two proof plugins.
2. **Upstream**: replica tiers in the snapshot, balancing, health, connection pool, HTTP/1, h2, and gRPC forwarding.
3. **Built-in plugins**: the remaining five plugins, one Kong-referenced spec each.
4. **Middleware callback and SDK.**
5. **TLS listener** on `8443` with SNI.
6. **Observability**: full `request.complete` fields and timings.

## Decisions

| Topic | Decision |
|---|---|
| Plugin set | Seven built-ins: `correlation-id`, `cors`, `ip-restriction`, `request-size-limiting`, `rate-limiting`, `request-transformer`, `response-transformer`. |
| gRPC-Web | Not translated by Vanguard and no `grpc-web` plugin. Services that need browser gRPC-Web enable it themselves, for example with `tonic-web`; Vanguard forwards those requests unchanged. |
| Plugin storage | A `plugins` table with its own admin collection, following Kong. This reverses design.md's earlier "no plugin table or plugin CRUD API" decision. |
| Plugin execution | Every built-in plugin is registered as SEC handlers on fixed phase events, in code-defined order. A disabled plugin's handler returns immediately. |
| Early responses | SEC gains a first-class `Flow { Continue, Stop }` handler output. |
| Touch policy | Vanguard never reads or modifies request or response bodies. It reads headers only where routing or an enabled plugin needs them and modifies them only for an enabled plugin or HTTP proxy requirements. |

## Touch Policy

| Level | Meaning | Applies to |
|---|---|---|
| Pass | Moved by ownership. Never copied, inspected, or rewritten. | Request and response bodies. Headers no handler asks for. |
| Observe | Borrowed in place. No copy. | Routing inputs: host, path, method, configured header predicates. `Content-Length` and `grpc-status` trailers. |
| Modify | Only by an enabled plugin with matching configuration. | For example, `correlation-id` adds one header. |

Vanguard always removes hop-by-hop headers (`Connection` and the headers it names, `Keep-Alive`, `Upgrade`, `Proxy-*`, and `TE` except `trailers`) and lets Hyper own message framing. It adds no `X-Forwarded-*` headers until a consumer needs them; sub-project 2 checks Hero's services for that need.

Bodies stream end to end with Hyper's backpressure. The only body wrapper is `Completion`, which passes each frame through unchanged. It records when the stream ends or is dropped and reads `grpc-status` from trailers.

## Layout

```
libs/
  plugins/                 new crate `vanguard-plugins`: configuration schemas only
    src/lib.rs             PluginName, PluginConfig, validate()
    src/<plugin>.rs        one typed configuration per plugin
  postgres/                plugins migration and entity; snapshot reader loads enabled plugins
  sec/                     Flow handler output
admin/controllers/
  plugins.rs               plugin collections and entity endpoints
proxy/src/
  server.rs worker.rs http.rs
  pipeline/
    mod.rs                 RequestPipeline: dispatches phases and builds responses
    phase.rs               Phase
    exchange.rs            per-request components
  routing/                 snapshot compilation, including RoutePlugins
  plugins/                 phase handlers, one file per plugin
  body/                    Completion observer
  upstream/                placeholder for sub-project 2
```

`proxy/src/orchestrator.rs` and `proxy/src/handlers/` move into `pipeline/`. `vanguard-plugins` has no Hyper or SEC dependency so the admin API and snapshot compiler share one validator.

## Phases

```rust
sec::orchestrator! {
    on Phase::Route    { async route::select; }
    on Phase::Access   { async correlation_id::access; async cors::access; async ip_restriction::access;
                         async request_size::access; async rate_limiting::access;
                         async request_transformer::access; async middleware::access; }
    on Phase::Balance  { async balance::select; }
    on Phase::Response { async correlation_id::response; async cors::response;
                         async response_transformer::response; }
    on Phase::Log      { async log::complete; }
}
```

This block is the target schedule. In this sub-project only `route::select`, `correlation_id`, `request_size`, the placeholder `balance::select`, and `log::complete` are registered; later sub-projects insert the remaining handlers at these positions.

Handler order follows Kong plugin priorities: correlation-id 100001, cors 2000, ip-restriction 990, request-size-limiting 951, rate-limiting 910, request-transformer 801, response-transformer 800. As in Kong, CORS preflight is answered before IP restriction runs. Service middleware runs after built-in access plugins. There is no rewrite phase because Vanguard has no global plugins.

| Phase | Runs | May modify | May answer locally |
|---|---|---|---|
| `Route` | Every request | `MatchedRoute` | `404` |
| `Access` | After a route matches | `RequestHead` | Plugin or middleware decision |
| `Balance` | After access passes | `UpstreamTarget` | `503` |
| `Response` | Every response for a matched route, including local responses | `ResponseHead` | No |
| `Log` | Once, when the response completes or is dropped | Nothing | No |

An unmatched request has no route, so no plugin handlers run for it. In this sub-project, `balance::select` always answers `503`.

## Per-Request Components

| Component | Writer | Purpose |
|---|---|---|
| `RequestHead` | `http.rs` | The moved `http::request::Parts` and peer IP. Handlers borrow individual headers. |
| `MatchedRoute` | `Route` | `Arc<Snapshot>` and route index; provides `plugins()`. |
| `LocalResponse` | Any handler that stops | Status, headers, and an optional small static body. |
| `UpstreamTarget` | `Balance` | Selected replica; filled by sub-project 2. |
| `ResponseHead` | Pipeline | Status and headers of the upstream or local response. |
| `RequestTimings` | Pipeline | Monotonic phase timestamps. |

Per-worker state lives in the SEC `World`: the routing snapshot cell and plugin state such as rate-limit counters. Plugin state is separate from the snapshot so reloads do not reset it. Mutable state uses `RefCell` on the worker thread and is never shared across threads.

## SEC `Flow`

`impl HandlerOutput for Flow` maps `Flow::Stop` to a hidden `sec::Error::Stopped` signal that unwinds the executor through its existing error paths; `executor::run` converts it back to `Ok(())`, so `dispatch` never returns it. No later handler or event block of that dispatch starts, and pending follow-up events are discarded. Inside a `parallel { }` group, siblings still running are dropped, exactly as they are after an error. (The design review assumed they would finish; the implementation keeps SEC's single cancellation rule instead. Vanguard's schedule has no parallel groups.) The `orchestrator!` syntax does not change. This change diverges from Cosin's copy of SEC.

`sec::Error` keeps meaning a failure.

## Plugin Handler Contract

```rust
pub async fn access(
    route: Read<'_, MatchedRoute>,
    head: Read<'_, RequestHead>,
    mut local: Mut<'_, LocalResponse>,
) -> sec::Result<Flow> {
    let Some(config) = route.plugins().request_size() else {
        return Ok(Flow::Continue);
    };
    if config.exceeds(head.content_length()) {
        local.set(StatusCode::PAYLOAD_TOO_LARGE, config.message());
        return Ok(Flow::Stop);
    }
    Ok(Flow::Continue)
}
```

`RoutePlugins` has one `Option<Arc<Compiled>>` field per built-in plugin. A route-level plugin replaces the service-level plugin with the same name. Service-level compiled configurations are shared by `Arc` across that service's routes.

## Request Flow

```rust
async fn handle(&self, request: Request<Incoming>, peer: IpAddr) -> Response<ResponseBody> {
    // 1. Move the request head into components; keep the body untouched.
    // 2. Dispatch Route, Access, Balance in order. On Flow::Stop, use LocalResponse.
    // 3. Otherwise forward the untouched body and await the upstream response head (sub-project 2).
    // 4. Dispatch Response on the upstream or local response head.
    // 5. Wrap the response body in Completion, which owns the components and dispatches Log on drop.
}
```

`Log` handlers must not await I/O because they run from `Drop`. They emit one bounded log record.

## Failure Handling

| Failure | Behavior |
|---|---|
| A handler returns `sec::Error` | Answer `500` with category `pipeline_error`. Run `Response` and `Log` when a route matched. |
| Middleware callback is unreachable or times out | Answer `502` or `504` and stop. The upstream is never contacted. |
| No eligible replica | Answer `503` before sending upstream bytes. |
| Upstream fails after streaming starts | Do not retry or replay. Close the HTTP/1 connection or reset the h2 stream. Do not synthesize a gRPC status. `Completion` records `UpstreamError`. |
| Client disconnects | Hyper drops the response body. `Completion` records `ClientGone` and dropping the upstream request cancels it. |

## Plugin Configuration

### Schemas

`vanguard-plugins` exposes `PluginName` and `validate(name, &serde_json::Value) -> Result<PluginConfig, ConfigError>`. Each configuration uses `deny_unknown_fields`, applies Kong defaults, and is stored normalized so reads show the effective configuration.

### Storage

```
plugins(
  id          VARCHAR(26) primary key, application ULID
  service_id  VARCHAR(26) not null, references services(id) on delete cascade
  route_id    VARCHAR(26) null, (service_id, route_id) references routes(service_id, id) on delete cascade
  name        TEXT not null
  config      JSONB not null, object
  enabled     BOOLEAN not null default true
  unique nulls not distinct (service_id, route_id, name)
)
```

The migration drops `services.plugins TEXT[]`, which the admin API currently requires to be empty. `NULLS NOT DISTINCT` requires PostgreSQL 15 or later.

### Admin API

| Path | Methods |
|---|---|
| `/services/{service}/plugins` | `GET` list, `POST` create |
| `/services/{service}/routes/{route}/plugins` | `GET` list, `POST` create |
| `/plugins/{id}` | `GET`, `PATCH`, `DELETE` |

Creating a duplicate plugin for the same service and route returns `409`. An unknown plugin name or invalid configuration returns `400`. Writes lock the owning service row and advance the configuration revision in the same transaction. Kong's top-level `/routes/{route}/plugins` path is not offered because route names are unique only within a service.

### Snapshot Compilation

`SnapshotRows` includes enabled plugin rows. The proxy compiles each `PluginConfig` into its runtime form once per revision. A stored configuration that fails to compile rejects the candidate snapshot and keeps the previous snapshot active.

With multiple workers, `rate-limiting` with `policy: local` counts per worker. Sub-project 3 decides whether to divide limits by the worker count; record the question in `research/hard-problems/`.

## Proof Plugins

This sub-project fully implements two plugins to prove the contract. Each follows the `kong_plugin_reference` flow in AGENTS.md at a recorded Kong release.

- **`correlation-id`**: reads or generates a request ID in `Access` and echoes it in `Response` when configured. It modifies headers in both phases.
- **`request-size-limiting`**: compares `Content-Length` with the limit and answers `413` before forwarding. With `require_content_length: true`, a request without `Content-Length` is rejected. Otherwise it passes through without counting body bytes. This intentionally differs from Kong, which can inspect bodies without `Content-Length`.

The other five handlers are added in sub-project 3. Until then they are not registered.

## Verification

| Area | Checks |
|---|---|
| SEC | `Flow::Stop` ends a sequence; inside `parallel { }`, running handlers finish and later declarations do not start; no follow-up events after stop. Existing SEC tests pass. Run focused executor tests under Miri where supported. |
| Plugin schemas | Unknown names and fields are rejected; Kong defaults are normalized; adapted Kong cases for the two proof plugins pass. |
| PostgreSQL | Migration works on a fresh database and on existing data; duplicate service-level plugins are rejected; route and service deletion cascade. These tests need PostgreSQL and are ignored by default. |
| Admin API | Create, list, get, patch, and delete; `409` duplicate; `400` unknown plugin or invalid configuration; each successful write advances the revision once; failed writes leave it unchanged. |
| Snapshot | Route plugins override service plugins; service plugins share one compiled `Arc`; invalid stored configuration keeps the previous snapshot. |
| Pipeline | Through the real listener: unmatched requests return `404` without plugin headers; matched requests return `503` with a correlation ID; a request over the size limit returns `413` with a correlation ID without reading its body; each request, including a client disconnect, emits exactly one `request.complete`. |
| Performance | Release build: compare dispatch with all phase handlers registered but disabled against a schedule without plugin handlers. Record workload, rustc version, target, machine, sample count, spread, and p50/p99. Confirm ready idle RSS stays at or below 8 MB with plugins in the snapshot. |

## Documentation Updates

- Update design.md for the plugin table and admin API, the five phases, the touch policy, and gRPC-Web pass-through.
- Add `research/hard-problems/rate-limiting-across-workers.md`.

## Out of Scope

Upstream forwarding and balancing, the remaining five plugin implementations, middleware callbacks, TLS, global plugins, `X-Forwarded-*` headers, and gRPC-Web translation.
