# Vanguard Proxy Design

Vanguard Proxy is an internal gateway for Midwess services. It takes Kong's service-to-route model and targets lower request latency and memory use for internal workloads. [Hero](https://github.com/midwess/hero/tree/1eef4706c54a89eba46c0340dfda01b79bfe639b) is a reference for existing use cases. Services integrate through Vanguard's own Rust client library. The gateway design below is planned; the [SEC workspace crate](libs/sec/Cargo.toml) has already been imported from Cosin.

## Runtime and Listeners

| Port | Listener | Responsibility |
| --- | --- | --- |
| `8001` | Actix Web, private admin listener | HTTP/JSON registration, lookup, and removal |
| `8000` | Hyper proxy listener | HTTP/1.1, cleartext HTTP/2, native gRPC with trailers, WebSockets, and server-sent events |
| `8443` | Hyper HTTPS proxy listener | TLS termination for the same protocols, with ALPN for `h2` and `http/1.1` |

Like Cosin, Vanguard runs proxy workers on separate OS threads. Each worker owns a Tokio current-thread runtime, a `LocalSet`, and its SEC `World`. The workers accept from cloned handles to the same socket and run each connection on the thread that accepted it. The supervisor runs one Actix admin listener and one PostgreSQL refresh task. When `VANGUARD_PROXY_WORKERS` is unset (or `auto`), the gateway starts one worker per available CPU, at most 32; on Linux that follows the container's CPU quota, and a container without one sees every host CPU. Set a count from `1` to `32` to override it: `1` keeps the single-core footprint and exact per-instance local rate limits. A worker costs about 0.2 MB at rest and 0.43 MB after it has served traffic ([cost budget](research/measurements/2026-12-17-cost-budget.md)). Thread-per-core was kept over Osant's SEC `Threaded` executors after measurement: for the gateway's request shape, light handlers on several events, `Threaded` used 2.4 times the CPU per request at four threads ([record](research/measurements/2026-12-17-sec-execution-model.md)). The global connection budget is divided among the workers; the HTTPS listener has its own budget of the same size. A request is single-hop: it runs from accept to completion on the thread that accepted its connection, with no cross-thread handoff. Each worker compiles its own SEC orchestrator ([`libs/sec`](libs/sec/src/lib.rs), Osant's engine with `Flow` added) and dispatches locally. Scheduler operations return `sec::Result`; handlers that return a domain value or error can use `ReturnValue` and `Returned<T>`.

Start the [gateway application](proxy/src/server.rs) with `cargo run` from the workspace root. Its entry point loads routing configuration from migrated PostgreSQL, starts the Hyper workers, and invokes the separate [Actix Web admin crate](admin/server.rs) on the supervisor runtime. The cleartext listeners bind to `127.0.0.1` by default. Override them with `VANGUARD_PROXY_ADDR` and `VANGUARD_ADMIN_ADDR`. Enable admin on one instance and set `VANGUARD_ADMIN_ENABLED=false` on proxy-only replicas. `GET /healthz` checks admin liveness without querying Postgres. The proxy returns `404` for unmatched requests and forwards matched ones to their replicas.

Bound connections, pending admin writes, and request-head reads. Inspect the URL and relevant headers for routing and middleware. Never collect, retain, or spill an entire proxied body. Stream request and response bodies with backpressure and reuse upstream connections. A slow client or upstream must yield without blocking other requests. The admin API uses JSON; proxy request and response bodies retain their application format.

The imported [connection crate](libs/connection/src/lib.rs) replays a bounded prefix already read during raw socket inspection, then reads directly from the underlying socket. Incidental body bytes in that prefix are passed through without inspection. Use an HTTP codec for request boundaries, keep-alive, and multiplexed HTTP/2 streams; the raw connection wrapper is not a body parser. The same crate contains Cosin's temporary-file pool behind the `file-pool` feature on Unix. The proxy stream never uses it for request or response bodies.

### HTTPS and Certificates

- Terminate TLS at Vanguard on `8443`, following [Kong's proxy listener layout](https://developer.konghq.com/gateway/configuration/#proxy-listen). Deployments can map external `443` to `8443` or override the bind address. Keep `8000` available for explicitly allowed cleartext traffic. Keep the admin listener private.
- Use rustls with TLS 1.2 and 1.3 and ALPN for `h2` and `http/1.1`. Route the decrypted request with the same HTTP host, caller-group, and middleware rules as the cleartext listener. Keep request and response streaming, including gRPC trailers, unchanged by TLS termination.
- Load certificate chains and keys from mounted PEM files and from the managed certificates in PostgreSQL (below). Select certificates by [SNI](https://developer.konghq.com/gateway/entities/sni/): an exact name wins over a `*.example.com` single-label wildcard, then the default certificate applies. The default file is optional; without it, a client whose SNI matches nothing, or that sends none, fails the handshake. An invalid configured file stops startup. Keep private keys out of logs. Validate a new certificate set before replacing the active one; a failed reload leaves it in service.
- Enable the listener with `VANGUARD_TLS_ENABLED=true` and `VANGUARD_TLS_ADDR` (default `127.0.0.1:8443`), with an optional default certificate in `VANGUARD_TLS_CERT` and `VANGUARD_TLS_KEY` (both or neither). `VANGUARD_TLS_SNI_CERTS` lists further `chain=key` pairs. Certificates are selected by the DNS names in their subject alternative names, the default's included; a name in two certificates is rejected. `SIGHUP` reloads the files.
- Use the `ring` provider (smaller than `aws-lc-rs`, without post-quantum key exchange) and offer only X25519 and P-256. rustls 0.23 servers rank P-384 above both, so a client listing P-384 with an X25519 key share would otherwise get a HelloRetryRequest and a slow `ring` P-384 exchange ([measurement](research/measurements/2026-12-15-tls.md)).
- Treat TLS from Vanguard to a replica separately from client TLS. Verify the certificate against the replica URL's host, which can be a DNS name or an IP address with a matching IP subject alternative name. If a replica has a stored dial IP, connect to it without changing the URL's authority or TLS verification name. Internal certificate authorities can be configured without disabling verification (`VANGUARD_UPSTREAM_CA_BUNDLE`, added to the webpki roots).

### Managed Certificates

The admin issues and renews certificates for the domains in `VANGUARD_TLS_DOMAINS`, ported from midwess/gate-man's `cert generate` ([acme module](admin/acme/mod.rs)). Setting the variable turns the feature on; there is no API for adding domains.

- **What is issued.** One Let's Encrypt certificate per domain, covering `domain` and `*.domain`.
  - Control is proved with DNS-01 TXT records created through the Cloudflare API in the domain's existing zone (`zone` lookup, create, and delete by record ID). Every created record is deleted again.
  - Libraries are those gate-man uses: `instant-acme` (with ring and rcgen) and `x509-parser`. Cloudflare is called directly instead of through `dns-update`, which would add reqwest, hickory, and aws-lc-rs or OpenSSL to the binary.
  - HTTPS uses the bundled web PKI roots, not the OS trust store.
- **What is stored.** All state is in PostgreSQL: `acme_accounts` (one account per directory, reused), `managed_domains` (listed or retired, status, last error, back-off, lease, renewal request), and `tls_certificates` (chain and key as plain PEM, like Kong's certificates table).
- **When it renews.** A certificate renews at ⅔ of its actual lifetime: day 60 of today's 90-day certificates, day 43 of the 64-day ones Let's Encrypt issues from 10 Feb 2027, and day 30 of 45-day ones.
  - The admin checks at start, then hourly with up to 5 minutes of jitter.
  - A failure backs off from 1 h to 12 h and is recorded. `tls.certificate_expiring` is logged in the last 7 days.
  - A lease taken by an atomic `UPDATE` lets only one admin issue a domain.
  - A domain removed from the variable stops renewing; its certificate is served until it expires and is then deleted.
- **How proxies get it.** Storing a certificate advances the configuration revision in the same transaction. Each proxy loads the unexpired certificates with its routing snapshot and swaps its TLS set without a restart. A file certificate keeps the names it covers, and an unusable row is skipped and logged.
- **Emergency renewal.** `POST /tls/renew` (every listed domain) and `POST /tls/domains/{domain}/renew` renew at once, skipping the due time and back-off. They answer `202`, `409` while that domain is issuing, and `404` for an unlisted domain. `GET /tls/domains` reports status. These routes exist only when the feature is on.
- **Configuration.**
  - `CLOUDFLARE_API_TOKEN` (or gate-man's `CLOUD_FLARE_API_TOKEN`) needs `Zone:Read` and `DNS:Edit`. The admin refuses to start when domains are set without it.
  - Optional: `VANGUARD_ACME_EMAIL`, `VANGUARD_ACME_DIRECTORY` (default Let's Encrypt production), and `VANGUARD_ACME_CA_BUNDLE`.
- **Grants.** The proxy's read-only role needs `SELECT` on `tls_certificates`; the admin role needs read and write on all three tables. Database backups contain the private keys.
- **Tests** run against Pebble and pebble-challtestsrv (`compose.yaml`) and a fake Cloudflare API; no test reaches Let's Encrypt or Cloudflare. Where containers cannot resolve service names, start challtestsrv first and set `PEBBLE_DNS_SERVER=<its IP>:8053` for Pebble.

## Memory Budget

- **Idle:** Aim for 5 MB and stay at or below 8 MB RSS with the configured listeners ready, a representative routing snapshot loaded, and the minimum required idle connections. Lower is better.
- **Peak:** Stay at or below 50 MB RSS through normal traffic and bursts. Bound connections, concurrent HTTP/2 streams, queued work, and buffered bytes. Apply backpressure or reject excess work before allocating beyond those limits. Keep sufficient headroom for the runtime and allocator.
- **After a burst:** Release burst-only state as requests and streams finish. Trim idle buffers and connections as load falls, without waiting for a long idle timeout or requiring a restart. Once the burst workload has drained, return to at most 8 MB by the first one-second post-drain sample.
- **Result:** On Linux aarch64 (glibc), one worker: ready idle 6.8 MB, peak 15.9 MB, and 7.7–7.8 MB one second after HTTP, gRPC, and slow-upstream bursts drain ([acceptance record](research/measurements/2026-12-15-memory.md)). This needs the release profile's fat LTO, one codegen unit, and `opt-level = "s"` (7–10% below `opt-level` 3 in single-worker throughput); `malloc_trim(0)` while no client connection is open; and a 500 ms pool idle timeout. Remeasured on 2026-12-17 with jemalloc as the allocator and every 0.2.0 change, one worker: ready idle 9.0 MB (7.6 MB of it the binary), peak 19.3 MB, and 15.1 MB one second after the same bursts drain (11.4 MB after eight seconds). The idle and post-burst targets are missed, as they already were at `aaa0411` ([cost budget](research/measurements/2026-12-17-cost-budget.md), [hard problem](research/hard-problems/memory-targets-since-jemalloc.md)). Each additional worker adds up to 0.5 MB.
- **Allocator:** `#[hero::main(memory = "lean")]` ([midwess-hero](https://crates.io/crates/midwess-hero) 1.7) installs jemalloc for the gateway binary, and so for the admin it serves.
  - The lean profile uses one arena shared by every worker, small per-thread caches, and freed pages returned after 1 s by a background thread. That thread is not used on macOS.
  - It also turns transparent huge pages off on Linux before the first allocation.
  - The stripped macOS arm64 release binary grew from 7,727,680 to 8,224,272 bytes.
  - The results above were measured with glibc as the global allocator; re-measure them with jemalloc before relying on them. The idle `malloc_trim` task now reaches only memory that C code allocates with glibc.
- **Measurement:** Measure the Vanguard release process, including its runtime, allocator, routing state, and PostgreSQL and middleware client pools. Exclude the separate PostgreSQL and middleware processes. Use process RSS and the OS-reported peak RSS where available. Dropping Rust allocations does not prove RSS fell; verify reclamation on the deployment target.

## Container Image

[`Dockerfile`](Dockerfile) builds `midwesshub/vanguard`; [`.github/workflows/release.yml`](.github/workflows/release.yml) publishes it on every push to `master` as `latest` and as the 7-character commit, for `linux/amd64` and `linux/arm64`.

- **Contents:** `vanguard-proxy` (proxy and admin) and `migrate` in `/usr/local/bin`, on distroless `cc-debian13` (glibc, no shell), running as uid 65532. Listeners default to `[::]:8000` (proxy), `[::]:8001` (admin), and `[::]:8443` (HTTPS). Railway runs the start and pre-deploy commands in exec form, so `/usr/local/bin/migrate up` works as a pre-deploy command without a shell.
- **Build:** the workspace release profile (fat LTO, one codegen unit), with the symbol table stripped. The image defaults to `opt-level` 3 for throughput, overriding the profile's `"s"`; build argument `OPT_LEVEL=s`, or the workflow's manual `opt_level` input, restores the measured memory profile.
- **CPU:** each architecture builds on a native runner, Rust and C code tuned alike. `linux/amd64` targets `x86-64-v3` (AVX2, BMI2, FMA, MOVBE) and `linux/arm64` targets `neoverse-n1` (Armv8.2 with LSE atomics). A host without those features stops the gateway with SIGILL; build with `AMD64_CPU=x86-64-v2` or `ARM64_CPU=generic` for older hosts. Railway does not publish its CPU models.
- **Publishing:** each architecture is pushed by digest, started against PostgreSQL (migrations, health, a 404 with no routes, exit 0 on SIGTERM), and only then tagged. Docker Hub credentials come from the organization secrets `DOCKER_HUB_USERNAME` and `DOCKER_HUB_ACCESS_TOKEN`.
- **SDK:** the same workflow, in parallel with both image builds, publishes `vanguard-sdk` to crates.io when the version in `sdk/Cargo.toml` is not there yet, using the organization secret `CARGO_REGISTRY_TOKEN`. To release the SDK, raise that version. The package holds only `src/` and `HERO.md`; the tests and example need the workspace's admin crate.
- **Not measured:** neither the CPU tuning nor `opt-level` 3 has been measured in this image, and the memory results above predate both jemalloc and this image.

## Service Registration and Storage

- Provide a standalone Vanguard Rust SDK for service and middleware registration. The SDK owns the HTTP/JSON admin protocol and structured route types; callers do not need Hero or hand-written admin requests.
- **Service versions.** A service's rules belong to a service version: a SemVer 2.0.0 string the client chooses for each service on every registration, normally the app's `CARGO_PKG_VERSION`. Versions are ordered by SemVer precedence; build metadata is ignored and never stored. Vanguard never assigns a version.
- **Service rules** are the routes (with their replica groups, route plugins, and middleware chains), the service plugins, the upstream limits (`retries`, default 5, and connect, write, and read timeouts, default 60 s), the service's middleware chain, and the named middleware it provides (see Service Middleware). A service has no forwarding address. Routes add `strip_path`, `strip_prefix` (remove only a leading part of `path_prefix`, as Kong does before a regex capture), `preserve_host`, and `listeners`. A route that omits `listeners` is internal only (`["proxy"]`, port 8000); a public route lists `proxy_tls` (port 8443); an explicit `[]` is refused. `[]` (every listener) remains only in rules backfilled as version `0.0.0`. Routes can match host, path, method, headers, and caller IP group on the configured proxy listener. Listener ports are independent of replica ports; adding more ingress listeners does not change a replica's address.
- **Immutable rules.** Admin validates and normalizes a version's rules (defaults applied, plugin configuration normalized, lists sorted by name, host and header names lowercased) and stores them once per `(service, version)` in `service_versions` as JSONB, with a SHA-256 rules hash of the canonical form (keys sorted, `null` members left out). They never change; a registration of the same version with other rules is a `conflict`.
- **Startup registration.** Every app instance makes one `PUT /services/{service}/replicas/{replica_id}` per service at startup, with `{version, rules, replica}`. Admin applies it in one transaction under the service row lock: create the service if it is missing, store or compare the version's rules, upsert the replica with its version, recompute the current version and every replica's status, and advance the revision once. It answers `200 {status, version, current_version, reason?}`; only an invalid version or invalid rules answer `400`.
- **Current version.** The highest stored, non-withdrawn version that has a replica with matching rules. It is raised automatically and never lowered automatically, so an old instance that restarts cannot bring its rules back. An operator moves it with `PUT /services/{service}/current-version`, which withdraws every stored version above the target. A version whose rules are valid on their own but not against global state (a caller group that does not exist, or a middleware name another service's current version provides) is rejected as a whole: its rules are not stored, its replicas are `conflict`, and it is checked again on its next registration.
- **Materialization.** When the current version changes, its rules are written into the `routes`, `replica_groups`, and `plugins` tables and the service's limit columns, which the proxy reads as before. Routes and groups are upserted by name and plugins matched by scope and name, so their IDs, round-robin state, and rate-limit counters survive a version change. Memberships are rebuilt from each replica's group names.
- Use PostgreSQL with SeaORM entities and SeaORM/SeaQuery builders for queries and migrations. Persist services, service versions, routes, caller groups and their CIDRs, replicas, replica groups, and memberships. Use application-generated ULIDs for surrogate IDs and matching foreign-key types, and cascade deletes for service-owned records, including stored versions. Replica IDs are natural keys chosen by the client (see Replica Registration). Store plugins in a `plugins` table scoped to a service or one of its routes, each with a JSON `config` and an `enabled` flag. The migration that introduced versions stored each existing service's rules as version `0.0.0`, made it current, and gave its replicas `0.0.0` and status `current`.

### Replica Registration

`PUT /services/{name}/replicas/{replica_id}` is the startup registration: one replica under its replica ID, with `{version, rules, replica}`. `replica` holds the destination, the `weight`, and `groups`, replica group names that the rules' routes or provided middleware declare; the replica joins the group of that name on every route and named middleware that declares it. The replica ID is the identity of one app instance, chosen by the client, for example `RAILWAY_REPLICA_ID` or a pod name: an opaque string of 1–128 characters of `[A-Za-z0-9._:-]` other than `.` and `..`, compared case-sensitively. One instance uses the same replica ID under every service it serves. Admin validates the format on every replica path and is its only check: `replicas.id` is a `varchar(128)` without a CHECK constraint. Existing ULID replica IDs stay valid. The same `(service, replica_id)` replaces its address, weight, groups, version, and rules hash atomically. A replica may join multiple groups belonging to routes of the same service. Repeated registration never creates a second replica.

Each replica has a status, recomputed in the transaction of every registration and operator move, and shown in the replica views with its `version`, `groups`, and `rules_hash`:

- `current`: it runs the current version with the stored rules, and receives new requests;
- `outdated`: it runs a lower version with that version's stored rules, and receives no new requests;
- `conflict`: its rules differ from the rules stored for its version, or its version was rejected or withdrawn; it receives no requests.

Neither `outdated` nor `conflict` is refused, so a restart never crash-loops; the SDK's `register` returns the status and logs a warning or an error. The proxy compiles only `current` replicas and their memberships; requests already in flight finish on the snapshot they matched. `PATCH` changes replica fields only (destination, weight, groups by name); `version` comes only from startup registration. `DELETE /services/{name}/replicas/{replica_id}` is idempotent and removes only that replica and its memberships. Replicas are registered only by path: `POST /services/{name}/replicas` answers `405`.

The SDK's `AdminClient` takes the instance's replica ID at construction, validates it locally, uses it as the path ID of every replica call, and sends it as `Vanguard-Replica-Id` on every admin request. Admin accepts writes without the header, so operators can use `curl`. When the header is present on a write it must be one valid replica ID (`400` otherwise), and it is logged as `replica` on `admin.config_changed`. On a replica-scoped write (`PUT`, `PATCH`, or `DELETE /services/{name}/replicas/{replica_id}`, and `DELETE /replicas/{replica_id}`), a header that names another replica answers `403` before the request body is read, and nothing changes. The header attributes a write and catches an instance acting on another's registrations by mistake; it is not a credential. Reads ignore it.

`GET /replicas/{replica_id}` lists every registration of an instance across services, ordered by service name, each as the per-service replica view (with its `version` and `status`) plus `service` and `service_id`. `DELETE /replicas/{replica_id}` removes the instance from every service in one transaction: it locks the hosting services in ascending ID order in one statement, so concurrent instance removals cannot deadlock, and advances the revision once. Both answer `404` when the replica ID has no registrations. The SDK's `deregister()` sends the delete during graceful shutdown; there is no lease, so an operator removes a crashed instance's registrations the same way.

Each replica owns a complete destination URL. By default, Vanguard detects the replica's IP from the registration connection and builds the destination from that IP and the required `port` field. Detection uses the admin connection's socket peer: admin is internal and not behind the trusted balancers, so `VANGUARD_TRUSTED_IPS` (Client IP) does not apply to it. An optional `protocol` selects `http` (default), `https`, `grpc`, or `grpcs`. To register a URL directly, send `{"detect_ip": false, "url": "https://replica.internal:8443/"}` instead of separate `port` and `protocol` fields. `PATCH` preserves the destination unless address settings change; switching from URL mode to IP detection requires a port. Start fresh health state when a replica destination changes.

The destination migration copies the old service URL to each existing IP-detected replica and retains its dial IP. It leaves existing explicit replica URLs unchanged. Back up before applying: distinct replica destinations cannot be reconstructed as a single service URL on rollback.

### Admin API

The admin JSON API follows [Kong's collection and entity conventions](https://developer.konghq.com/admin-api/). `GET` collections accept `size` and an opaque `offset`, and return `{ "data": [...], "offset": ..., "next": ... }`. Named entities can be read by name or ID. Errors contain a `message` field.

Service rules change only through startup registration and the operator move of the current version, so the rule collections are read-only: services, routes, replica groups, and plugins answer `GET` only, apart from the idempotent `DELETE /services/{service}` (`204`), which removes the service with every stored version. Their former writes (`POST /services`, `PUT` and `PATCH /services/{service}`, `POST` on route, replica group and plugin collections, `PUT`, `PATCH` and `DELETE` on routes and replica groups, and `PATCH` and `DELETE /plugins/{plugin}`) answer `405`. Caller groups keep `POST` (`201`), `PUT` by name, partial `PATCH`, and `DELETE`. Replicas are registered by path and accept `PATCH` of replica fields and `DELETE`.

| Collections | Entity key |
| --- | --- |
| `/services` and `/caller-groups` | Name or ULID |
| `/services/{service}/routes` | Route name or ULID |
| `/services/{service}/routes/{route}/replica-groups` | Group name or ULID |
| `/services/{service}/replicas` | Replica ID |
| `/replicas/{replica_id}` (`GET` and `DELETE` only) | Replica ID, across every service |
| `/services/{service}/plugins` and `/services/{service}/routes/{route}/plugins` | Plugin ULID at `/plugins/{plugin}` |
| `/services/{service}/versions` (`GET` only) | Version |

The service views include `current_version`. `GET /services/{service}/versions` lists each stored version's `version`, `rules_hash`, `withdrawn`, and `current`, paged by version text; `GET /services/{service}/versions/{version}` adds its `rules`. `PUT /services/{service}/current-version` with `{"version"}` makes a stored version current and answers with the service view: `404` for a missing service or version, `409` with the reason when the target's rules fail the global-state check.

Middleware is declared in service rules, so there is no middleware endpoint: the former binding endpoints, `/services/{service}/middleware` and `POST /services/{service}/middleware/secret`, answer `404` like any unknown path. A route whose `path_prefix` starts with `/_vanguard` answers `400` (Reserved Path). Define caller-group membership with the caller group's `networks` array, and replica membership with the replica's `groups` names. Replica registration takes the admin connection's socket peer address (Replica Registration); forwarded headers are trusted only on the proxy listeners (Client IP).

### Local PostgreSQL

Run `mocker compose up -d --wait postgres`, then `cargo run -p vanguard-postgres --bin migrate -- up`. The local Compose service and Rust configuration default to `postgres://admin:shh@127.0.0.1:5432/vanguard_proxy`. To use another host port, set `POSTGRES_PORT` when starting Mocker and set `DATABASE_URL` to the matching URL before running migrations.

Migration sources live in `libs/postgres/migrations/`. After applying schema changes locally, regenerate the entities with SeaORM CLI 2.0.4:

```sh
DATABASE_URL="${DATABASE_URL:-postgres://admin:shh@127.0.0.1:5432/vanguard_proxy}" \
  sea-orm-cli generate entity --compact-format --banner-version patch -o libs/postgres/models
cargo fmt --all
```

## Proxy Instance Discovery

On Railway the admin service runs one replica and the proxy service runs many, across regions. Railway's private network does not route by locality and has no per-replica address, so clients choose proxy instances themselves.

- **Registry.** A proxy that knows its region (`VANGUARD_REGION`, else Railway's `RAILWAY_REPLICA_REGION`) keeps a row in `proxy_instances` with its region, private address, and ports ([registry](proxy/src/registry.rs), [queries](libs/postgres/src/instances.rs)).
  - The supervisor upserts the row every 5 s. An instance is live while `heartbeat_at` is under 15 s old by the database clock.
  - On a shutdown signal, the row is deleted before the listeners drain. Rows expired for over 10 minutes are purged when an instance starts.
  - A lease, not a held lock: a lock needs a transaction or session held open for the instance's life. An open transaction stops VACUUM, and a lock held by a frozen peer lasts until TCP keepalive notices.
- **Address.** The advertised address is chosen in this order:
  1. `VANGUARD_ADVERTISE_ADDR`;
  2. the listener's own address, when it is bound to one;
  3. the local address on the route to PostgreSQL, which is the private address on Railway.

  A loopback listener or an unusable address skips registration and logs why. On Railway, set `VANGUARD_PROXY_ADDR=[::]:8000`: environments created before 16 Oct 2025 are IPv6-only on the private network.
- **Database role.** The proxy's read-only role also needs `SELECT, INSERT, UPDATE, DELETE` on `proxy_instances`. Registration failures are logged and never stop serving.
- **Listing.** `GET /proxy-instances[?region=]` on the admin API returns live instances. Its `ETag` ignores heartbeats, so a client polling with `If-None-Match` usually gets `304`.
- **Client.** The SDK's [proxy directory](sdk/src/directory.rs):
  - Refreshes the list during a pick once it is 30 s (±10%) old. One caller refreshes at a time; a failed refresh keeps the cached list and backs off.
  - Prefers the caller's region, then `VANGUARD_REGION_ORDER`, then the other regions, choosing at random within a tier.
  - Skips an instance that refused a connection for 30 s and refreshes early, at most every 2 s.
  - [`GatewayHttp`](sdk/src/gateway.rs) retries only refused connections, on up to 3 instances. The `tonic` feature balances a gRPC channel over the best tier.
  - With no list and no admin, it uses `VANGUARD_PROXY_FALLBACK`, such as Railway's DNS name for the proxy service.

## Caller Groups and Load Balancing

1. Resolve the client IP once per request (Client IP, below): the socket peer, or the address that trusted proxies forwarded in `X-Forwarded-For`. Classify the client IP into a configured caller group by the longest matching IPv4 or IPv6 CIDR. One CIDR belongs to one group. An unmatched IP can use a route without a caller-group predicate. There is no geographic lookup.
2. Match the caller group and host together when both are specified. Check routes by descending priority and use the route ULID as a deterministic tiebreaker. For example, `office` and `partners` can both call `orders.internal` and match routes for the same service with different replica groups. Host-independent routes can still match by other predicates and be reached through the gateway's IP address.
3. Treat replica groups at the same priority as one tier for the matched route. Start with the highest priority and use weighted round-robin over its healthy replicas, with a default weight of one. Count each replica once per tier even if it is in more than one group at that priority. For a URL-backed replica, balance across its healthy resolved IPs without multiplying its configured weight.
4. Skip unhealthy IPs and replicas. Use a lower-priority group only when no eligible replicas or addresses remain in the preferred tier. Return `503` if every tier is unavailable. Keep replica health in memory, per worker: three consecutive connection failures or timeouts mark an address unhealthy, and a TCP probe every 5 s (1 s timeout) restores it after two successes. Retry only connection attempts that sent no request bytes, up to the service's `retries`. Fall back before sending request bytes upstream; never replay a streamed request or move an established gRPC stream. One exception counts as a connect failure: a connection opened for this request that the replica closes or resets before any response byte. The SDK closes a connection whose hello it refuses before reading any HTTP, so the request was not processed; Vanguard records the failure against the address's health, logs `upstream.hello_refused` (once per replica per 10 s on each worker), and sends the request again, with a new hello, to another replica within the same `retries`. Only a request whose body can be sent again is retried: an empty body, or bytes the gateway owns; a client's streamed body answers `502`. A pooled connection that closes mid-request is never retried. A replica that crashes after reading a request on a new connection looks the same, so such a request can run twice.

The [Kong Upstream reference](https://developer.konghq.com/gateway/entities/upstream/) distinguishes balancing among healthy targets from failover once all regular targets are unavailable. Vanguard uses that behavior with explicit priority tiers instead of a single backup flag.

### Client IP

`VANGUARD_TRUSTED_IPS` lists the proxies trusted to report the client address in `X-Forwarded-For`, like Kong's `trusted_ips`:

- It is a comma-separated list of IPv4 and IPv6 addresses and CIDR blocks, read once at startup; a change needs a restart. Spaces, tabs and empty entries are ignored, duplicates are allowed, and host bits after a prefix are ignored.
- An entry that is not an address or CIDR block (a host name, Kong's `unix:`, a prefix out of range), or an IPv6 entry in IPv4-mapped form, stops startup with an error naming it.
- It is empty by default: Vanguard trusts nobody, and the client IP is the TCP peer.
- A non-empty list is logged once at startup as `proxy.trusted_proxies`. The event is a warning when a network has prefix length 0 (`0.0.0.0/0` or `::/0`), because every client of that family can then choose its client IP.

The [client IP](proxy/src/client_ip.rs) is resolved once per request, at ingress, from the headers as received, before any header is removed or changed (so an `X-Forwarded-For` listed in `Connection` still counts):

1. The peer and every forwarded address are compared and reported in canonical form: an IPv4-mapped IPv6 address is its IPv4 address.
2. When the peer is not trusted, it is the client, and `X-Forwarded-For` is not read.
3. When the peer is trusted, `X-Forwarded-For` is walked from right to left, last header line first, skipping trusted addresses. The first untrusted address is the client. When every address is trusted, the leftmost is, because the hop to its right vouched for it. An absent or empty header leaves the peer.
4. Elements are separated by commas; spaces and tabs around them are trimmed and empty elements skipped. A usable element is an IP address, `IPv4:port` or `[IPv6]:port`.
5. The walk stops without guessing at an element it cannot use (a name, `unknown`, an inner space, a zone ID, non-UTF-8 bytes, more than 64 bytes) and after 16 elements, counting empty ones. It then keeps the last address it accepted: the peer or the last trusted hop. It never returns an address to the left of one it could not use, so a misbehaving hop yields a balancer's address, never one the client chose. One request makes it read at most 1,040 header bytes.

That one value feeds caller-group matching, `ip-restriction`, `rate-limiting`, the middleware callback's `client_ip`, and the `vanguard-client-ip` header on every forward (Connection Hello). Every `request.complete` logs `client_ip` and `peer`. Vanguard adds, removes and rewrites no forwarding header (only its own `vanguard-*` headers): a client's `X-Forwarded-For`, `X-Real-IP`, `Forwarded` and other `X-Forwarded-*` headers reach the replica as sent (hop-by-hop removal aside), so apps must not trust them. Vanguard never reads `X-Real-IP` or `Forwarded`.

Compared with Kong 3.9.5 with `real_ip_header = X-Forwarded-For` and `real_ip_recursive = on` (the realip module of nginx 1.25.3), the walk is the same, with these differences: the header and recursion are fixed; only commas separate elements (nginx also splits on spaces, so `a b` reads as two addresses there and as one unusable element here); the walk is bounded; `unix:` entries and PROXY protocol are not supported; an IPv4-mapped trusted entry is rejected instead of never matching; and Kong appends to `X-Forwarded-For` and sets `X-Real-IP` upstream, while Vanguard sets nothing.

Deployment:

- Trust only the balancers directly in front of Vanguard, and only balancers that append to or overwrite `X-Forwarded-For`. A range that also holds clients or private-network services lets any of them choose a client IP, and with it a caller group, an `ip-restriction` decision or a rate-limit key.
- A TCP passthrough in front of Vanguard (an L4 balancer or a TCP proxy) cannot add a header, so the client IP is the passthrough's address. Only PROXY protocol would fix that, and it is not supported.
- On Railway, keep the list empty: its edge's source addresses are not a published, stable range, and what is known comes from forum replies ([open problem](research/hard-problems/railway-edge-client-ip.md)).

## Request Pipeline

Hyper handles connection setup and HTTP decoding. The [request pipeline](proxy/src/pipeline/mod.rs) compiles the SEC schedule once per worker, and each HTTP request or gRPC stream gets its own components (request head, matched route, local response, response head, timings, termination, upstream target, plugin state). A matched route owns a reference to that request's configuration revision, so an update cannot change which route or policies the remaining handlers use.

| Phase (SEC event) | Responsibility |
| --- | --- |
| `Route` | Match the decoded head, client IP and listener against the in-memory snapshot. Answer `404` if no route matches. |
| `Access` | Run enabled built-in plugins in Kong priority order, then the route's middleware chain, one callback per named middleware in order. A handler that answers returns `Flow::Stop`, which ends the phase before later handlers start. |
| `Balance` | Select a healthy replica and address; retry failed connections before any request byte is sent. |
| Forward | Refuse a final upstream path under the reserved path (`404`). Stream the request and response with backpressure; preserve gRPC trailers and cancellation. |
| `Response` | Edit the response head (upstream or local) before streaming: plugins, then approved middleware headers. |
| `Log` | Emit `request.complete` once, when the body ends, fails, or is dropped. |

Touch policy: bodies pass through untouched; only routing inputs and enabled plugins read or change headers. Keep SEC scheduling at request boundaries rather than dispatching a handler for every body chunk.

Protocol handling at the boundaries:

- Hop-by-hop headers never cross Vanguard. The headers a client lists in `Connection` are removed at ingress, before any phase, so no plugin, middleware callback or replica sees them and a client can never remove a header a plugin or middleware sets. The fixed hop-by-hop fields (`Connection`, `Keep-Alive`, `Proxy-Connection`, `Proxy-Authenticate`, `Proxy-Authorization`, `Transfer-Encoding`, `Upgrade`, and `TE` other than `trailers`) are removed just before `Balance`; upstream responses lose both kinds ([headers](proxy/src/upstream/headers.rs)). Kong removes the listed request headers after its plugins ran instead. Like Kong, the one exception is `Upgrade: websocket` on an HTTP/1.1 request to an `http` or `https` replica: Vanguard asks the replica to switch, and on `101` the [connection that carried the request](proxy/src/http.rs) splices both sides in a [tunnel](proxy/src/tunnel.rs). The tunnel keeps the connection's listener slot, closes after the service's `read_timeout` without a byte in either direction, and closes when the gateway stops. Other `Upgrade` values are dropped, and a `101` the request did not ask for is a `502`. WebSockets over HTTP/2 (RFC 8441) are not offered, so browsers use HTTP/1.1 for them, as with Kong.
- Requests to HTTP/1.1 replicas carry one `cookie` field: separate fields from an HTTP/2 client are joined with `"; "` (RFC 9113 §8.2.3).
- Each HTTP/2 connection allows 32 concurrent streams. A client that opens more before it reads the gateway's SETTINGS gets `REFUSED_STREAM`, which is safe to retry.
- **Reserved path.** Services serve Vanguard's middleware callbacks under `/_vanguard/`, so Vanguard never forwards a client request whose final upstream path (after `strip_path` or `strip_prefix`, the `request-transformer` rewrite, and the replica base path, without the query) starts with `/_vanguard/`, or with the replica's base path followed by `/_vanguard/`. The path is percent-decoded once, repeated slashes are collapsed, and dot segments are removed before comparing; ordinary paths are compared without allocating. Such a request gets the unmatched-route `404` before any request byte is sent, is never retried, and does not count against replica health ([guard](proxy/src/upstream/reserved_path.rs)). Callbacks that Vanguard dials itself are not affected.
- The [protocol conformance suite](proxy/src/conformance/mod.rs) checks HTTP/1.1, HTTP/2, gRPC, WebSockets, and server-sent events through the real listeners, over cleartext and TLS, against HTTP/1.1 and h2c replicas.

## Built-In Plugins and Config Reloads

- Register the complete set of built-in plugin handlers in SEC at startup, in Kong 3.9.5 priority order: `correlation-id` (100001), `cors` (2000), `ip-restriction` (990), `request-size-limiting` (951), `rate-limiting` (910), `request-transformer` (801), `response-transformer` (800). Plugins are declared in a version's service rules, at service or route scope (a route's plugin replaces the service's of the same name on that route), and stored as rows when that version becomes current; Kong-style plugin collections read them. An unknown name or invalid config makes the registration `400`, and disabled rows never reach the snapshot. Each plugin's intentional differences from Kong are documented with its config in [`libs/plugins`](libs/plugins/src/lib.rs): for example, `rate-limiting` supports only the `local` policy and counts per worker, `consumer` limits fall back to the client IP, transformers reject body edits, and `response-transformer` never writes framing headers.
- There is no gRPC-Web plugin. gRPC-Web requests pass through as ordinary HTTP to replicas that speak it.
- Vanguard generates a request ID for every request, for its logs and the `vanguard-request-id` header on every forward. Other request-ID headers are added only by the `correlation-id` plugin.
- The [routing snapshot](proxy/src/routing/snapshot.rs) holds services and their plugin selections, compiled routes, caller CIDRs, and the gateway's active signing key, read in the same transaction (see Connection Hello). The supervisor publishes one immutable snapshot per revision. Each worker stores a shared reference in its local SEC `World` and swaps that reference when it receives an update. Workers do not copy the routing tables or lock on the request path. The rule tables hold only each service's current version, so all persisted routes are eligible; only `current` replicas are, and their memberships. Replica groups, enabled plugins, and each service's current version (whose rules hold the middleware chains and the named middleware it provides) load in the same snapshot transaction. The snapshot resolves every chain to indices of named middleware, or marks it with the first name no current version provides; a name two services provide rejects the snapshot.
- Run a single admin writer. Use PostgreSQL transactions for overlapping requests and lock the service row for writes to its child records. Admin advances the shared revision and emits a PostgreSQL `NOTIFY` on `vanguard_config` in the same transaction. A rolled-back write emits no notification and leaves the revision unchanged. `GET /config/revision` returns the current revision.
- Configure a read-only database role with `VANGUARD_PROXY_DATABASE_URL`; local development falls back to `DATABASE_URL`. [Kong's versioned router rebuild](https://github.com/Kong/kong/blob/3.9.5/kong/runloop/handler.lua#L340) keeps the active router until a replacement is ready. Vanguard subscribes with `LISTEN` before the initial read and loads each revision and its rows in one read-only repeatable-read transaction. Compile before publishing; a failed reload keeps the previous snapshot. Check the stored revision every five seconds and after reconnect to catch missed notices.
- Proxy requests use the current snapshot without querying Postgres or rebuilding the SEC schedule. Keep live upstream health and round-robin counters separate so an unrelated config update does not reset them.

### Kong Reference for Plugin Implementation

Before implementing or changing a built-in plugin, review the closest [Kong plugin implementation](https://github.com/Kong/kong/tree/master/kong/plugins), its schema, documentation, and [tests](https://github.com/Kong/kong/tree/master/spec/03-plugins) at a recorded release or commit. Trace where it runs, how it interacts with other plugins, and which defaults and failure paths affect callers. For example, CORS work should check preflight short-circuiting and response-header behavior, including when the upstream returns an error.

Turn applicable Kong cases into Vanguard tests and compare outcomes against the referenced Kong release where practical. Record intentional differences and gaps, including when no direct Kong counterpart exists. This requirement applies only to built-in plugin behavior. Plugins must still follow Vanguard's streaming and memory constraints; the gateway runtime and the SDK's middleware callback protocol keep their own design.

## Service Middleware

A middleware provider is a normal service. It declares named middleware in its versioned rules, and serves each one's callbacks on its normal private listener with Axum middleware. Consumers list the names they want, in order, as their middleware chain. Vanguard calls the chain before forwarding, on the providers' current replicas, and never stores function references, function names, or layer definitions.

Use Axum's actual middleware API in the SDK: `middleware::from_fn` and `from_fn_with_state`, `Request`, `Next`, and `IntoResponse`. Support `State` for application dependencies and `Extension<GatewayContext>` for gateway metadata. Compose layers locally with Tower's `ServiceBuilder`, in its normal request order, and serve the whole stack as one named middleware with `middleware::callback(layers)`, mounted at the declared path:

```rust
use axum::{
    Router,
    extract::{Request, State},
    http::header::SET_COOKIE,
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use tower::ServiceBuilder;
use vanguard_sdk::{NamedMiddleware, ReplicaGroupDefinition, middleware::callback};

async fn authorize(State(auth): State<AuthState>, mut request: Request, next: Next) -> Response {
    let session = match auth.check(request.headers()).await {
        Ok(session) => session,
        Err(rejection) => return rejection.into_response(),
    };
    session.apply_upstream_headers(request.headers_mut());

    let mut response = next.run(request).await;
    for cookie in session.replacement_cookies {
        response.headers_mut().append(SET_COOKIE, cookie);
    }
    response
}

// Served at `/_vanguard/middleware/auth` by the provider's replicas in group `default`.
let declared = NamedMiddleware::new("auth", vec![ReplicaGroupDefinition { name: "default".into(), priority: 0 }]);
let app = Router::new().merge(api).nest(
    &declared.path,
    callback(
        ServiceBuilder::new()
            .layer(middleware::from_fn_with_state(auth, authorize))
            .layer(middleware::from_fn(audit_request)),
    ),
);
// `declared` goes into the provider's `ServiceRules::provided_middleware`.
```

`next.run(request)` runs the next local layer. The final SDK service returns a placeholder response with a private approval marker in its extensions. Layers can decorate this response with headers. It does not call the real upstream, so middleware cannot inspect its response status or body. Returning a response without the marker short-circuits forwarding, even if that response is `2xx`. A layer that calls `next.run` can still short-circuit by returning a new response instead of the approval response.

- **Named middleware.** A provider's rules list `provided_middleware`, each with a global `name` (1–128 of `[A-Za-z0-9._~-]`), a `path` under `/_vanguard/` (`/_vanguard/middleware/{name}` by default in the SDK, at most 256 bytes), a `timeout_ms` (default 1000, at most 600000), at most 32 `forward_headers` (request headers copied into the callback, such as credentials), and at least one `replica_groups` entry (`{name, priority}`). The provider's current replicas in those groups serve the callbacks, grouped into tiers by the declared priorities. A definition is part of the rules, so changing it means raising the provider's version.
- **Name ownership.** A name belongs to the service whose current version provides it. A version of another service that provides an owned name is rejected as a whole (its replicas are `conflict`, the reason names the owner, and its current version keeps serving); the operator move to such a version answers `409`. Claims are checked in the registration transaction under the `gateway_revision` row lock, taken after the service row lock, so two services claiming one name at once serialize and only one owns it. The owner transfers a name by publishing a version without it; a waiting version of another service becomes current at its next registration. A name only an outdated version declares is free.
- **Chains.** `rules.middleware` is the service's ordered chain. A route inherits it unless the route's own `middleware` replaces it; `[]` turns middleware off for the route. A chain has at most 8 names and no duplicates, and may name middleware no service provides yet.
- **Order and merging.** Callbacks run in chain order. An approval's request header edits apply to the request head before the next callback, so later middleware read the edited head in their `forward_headers`, and a later `set` replaces an earlier value. Approved response headers merge in order: a later header replaces earlier values of the same name, except `Set-Cookie`, which is appended. A `respond` decision stops the chain and answers the client, with earlier approvals' response headers merged under its own; the upstream is not contacted.
- **Failures.** A name in the matched route's chain that no current version provides answers `503 {"message": "The middleware {name} is not registered"}` before any callback runs. A timeout answers `504`. Any other failure answers `502`: a provider with no eligible current replica, a refused or broken connection, a non-`200` answer (as the SDK gives `401` for a callback off a verified connection or for a middleware the service does not provide), or an invalid decision. In every case the request is not forwarded, earlier approvals are dropped, and a warning naming the middleware is logged once per name per 10 s on each worker.
- **Dispatch.** Each callback chooses a provider replica like an upstream request: its own weighted round-robin rotation per (provider, name) over the middleware's tiers, address health, address rotation, and the per-worker connection pool, with the provider's connect and write limits. A connection that fails before any byte is sent is retried once on another replica, as is a callback on a new connection the replica closes before answering (it refused the hello); nothing else that may have reached the provider is resent. `timeout_ms` covers selection, connect, the retry, and the exchange. Connect failures and timeouts count against address health; a response head counts as success.
- Keep built-in plugins registered in SEC at startup and the middleware dispatch step generic. A middleware or chain change updates the compiled snapshot without rebuilding the SEC schedule. `middleware_us` covers the whole chain.

### Callback Protocol

- Vanguard sends `POST {replica base path}{middleware path}` to the chosen replica, as HTTP/1.1 for `http` and `https` replicas and HTTP/2 for `grpc` and `grpcs` ones, with JSON `{"method", "authority", "path" (with query), "headers": {name: [values]}, "client_ip", "service", "route", "request_id", "middleware"}`, never the body. `headers` holds only the middleware's `forward_headers`, as earlier middleware in the chain left them; `middleware` names the middleware called, so one app can serve several names.
- Every callback goes over a connection that opened with a connection hello (Connection Hello) naming the provider's `name@version` and the replica's ID; the callback itself carries no signature and no `vanguard-*` header. The SDK serves the provider from a `VanguardListener`, which closes any connection without a valid hello, and `middleware::callback(&verifier, layers)` answers `401` before any layer runs to a callback that did not arrive on such a connection or names a middleware the hello's service version does not provide; Vanguard treats that as a failed callback (`502`). The per-binding HMAC secret is gone (Decisions Made).
- The answer is `{"decision": "approve", "request_headers": {"set": {...}, "remove": [...]}, "response_headers": {...}}` or `{"decision": "respond", "status", "headers", "body"}`, with header values as a string or an array of strings, and at most 64 KiB. `set` replaces every earlier value of a header, so identity headers cannot be spoofed, and its values lose leading and trailing spaces and tabs, so the value Vanguard forwards is the one an HTTP/1.1 replica parses. Edits to `host`, framing headers or any `vanguard-*` header are invalid.
- Each middleware in a chain adds about one callback round trip: over loopback with one connection, 27–47 µs at p50 each, the same as one HMAC-signed binding before ([chain measurement](research/measurements/2026-12-17-middleware-chain.md), on a shared host; [single callback](research/measurements/2026-12-15-middleware.md)). Saturation throughput with chains is not measured yet.

### Authentication Middleware

JWT validation and browser session renewal are applications of the middleware API. A shared auth service provides one named middleware that every protected service lists. The handler owns credential formats, validates credentials for the matched service, and handles issuance, refresh, and revocation itself or through its identity provider. Vanguard uses the middleware's decision and does not depend on JWT libraries, signing keys, or another service's database.

- Follow Cosin's bearer precedence and cookie renewal behavior (`../cosin/api/src/http/authentication.rs`, `../cosin/api/src/http/cookie.rs`). Invalid bearer credentials do not trigger cookie fallback. The auth handler can renew a missing or confirmed-expired browser access cookie when a valid refresh credential is available and the session authority approves. The handler is responsible for origin checks, CSRF protection, and session matching.
- On approval, the handler can remove consumed bearer or session-cookie credentials from the upstream request, attach verified identity, and return replacement `Set-Cookie` headers. Keep unrelated cookies. Services trust that identity through the connection hello: a request on a verified connection came from Vanguard after every check passed, and `vanguard-route` names the route under the service version the hello names. Rules are immutable per version, so the service knows whether that route's chain sets the identity header; only then is the header Vanguard's. A client can neither replace such a header (`set` replaces every value) nor remove it (ingress removes the names a client lists in `Connection` before any middleware runs). Network trust covers confidentiality only. Services retain their own business authorization. Login exceptions, if needed, are explicit.

### Deployment Rule

Admin and every service behind Vanguard, middleware providers included, must have no public domain and no public port: they are reachable only on the private network or through Vanguard. Network trust covers confidentiality and in-flight integrity, because traffic behind Vanguard is plaintext; a connection's origin comes from its connection hello. Any client on the private network can claim an unowned middleware name, as it can register any service, because admin has no authentication. The reserved-path guard keeps client requests away from callback endpoints as defense in depth.

## Connection Hello

Vanguard opens every connection to a replica, for upstream forwards and middleware callbacks alike, with a connection hello: a signed PROXY protocol v2 preamble ([encoder](proxy/src/hello/mod.rs)) that proves the connection comes from Vanguard and names the replica and service version it is meant for. The SDK's `HelloVerifier` checks it before any HTTP ([verifier](sdk/src/hello.rs)). It replaced a per-request `Vanguard-Signature` (2026-12-17): one ed25519 signature per new connection instead of one per request and callback.

- **Preamble.** A standard [PROXY protocol v2](https://www.haproxy.org/download/2.9/doc/proxy-protocol.txt) header, version 2 and command `PROXY`, TCP over IPv4 (`0x11`) or IPv6 (`0x21`, IPv4 mapped when the families differ). The address block is the connection's own endpoints: Vanguard's local address and port as the source, the replica address it dialed as the destination. It cannot carry the client address: a pooled connection serves many clients. One TLV of type `0xE0` (the range the specification leaves to applications) ends the header; its value, integers big-endian, is the format `1` (u8), the key generation (u32), the signing time in unix seconds (u64), the service as `name@version` (u16 length, bytes), the replica ID (u16 length, bytes), and the ed25519 signature over every preamble byte before it. The longest is about 530 bytes. A pinned worked example is in the encoder's and the SDK's tests.
- **When.** Written as the first bytes of every new upstream connection, after the TCP connect and before HTTP; for `https` and `grpcs` replicas before the TLS ClientHello, as a PROXY-protocol listener expects. The connect timeout covers it. Signed once per connection; nothing per request. A pooled connection is reused only for requests to the same service version and replica its hello named (`pool::HelloIdentity`), so one replica serving two services, or a new version at an old address, gets its own connections.
- **Per-request facts.** Plain headers Vanguard sets on every forward as the last change to the head: `vanguard-client-ip` (Client IP), `vanguard-request-id`, `vanguard-route` and `vanguard-listener` (`proxy` or `proxy_tls`). `HeaderMap::insert` replaces any value a plugin wrote. Ingress removes every `vanguard-*` header a client sends, after the client IP is resolved and before any phase, and an approval that sets or removes one is invalid. Callbacks carry their facts in the JSON body instead.
- **Verification** (SDK, before any HTTP, closing the connection on the first failure): at most 1,024 bytes within 3 s (configurable); a PROXY v2 header with command `PROXY` over TCP and exactly one TLV, the hello, ending it; format `1`; a known key generation (an unknown one is refetched from `GET /signing-keys` once, single-flight, at most every 30 s); the ed25519 signature; a signing time within 30 s of the app's clock either way; `name@version` one the app registered; the replica ID its own; the source equal to the TCP peer and the destination equal to the connection's local address (IPv4-mapped addresses compared as IPv4). The SDK's `VanguardListener` owns the accept loop: it verifies each connection on its own task (at most 1,024 pending), closes and counts the ones that fail (`sdk.hello_rejected`, at most one line a second), and yields only verified connections. `serve` (Axum) and the listener's `incoming` (tonic) serve only those; every request carries the connection's `ConnectionHello`, and `RequireHello` answers `403` to a request without one, so a router mounted elsewhere by mistake fails closed. `verify_hello` is the low-level check for custom accept loops and TLS.
- **What it proves.** A connection that passed was opened by Vanguard, with the gateway key, for this replica of this service version, so every request on it went through Vanguard's routing, plugins and middleware. It does not encrypt, and it does not protect a connection after its hello from an attacker on the network path who can both read and inject packets; replaying a captured hello needs the original connection's source address and port within 30 s. Decided as acceptable for the private network (2026-12-17); TLS to replicas is the answer where it is not. A NAT or port mapping between Vanguard and a replica breaks the address check.
- **Key.** Migration `m20261216_000004` creates `signing_keys` (ULID `id`, unique `generation` ≥ 1, `algorithm` `ed25519`, `public_key`, `private_key` as a PKCS#8 v2 document, `created_at`, `retired_at`) and generates one key pair as generation 1; its `down` refuses, because a new key under generation 1 would break every verifier that cached the old one. The proxy reads the active key (the highest generation not retired) with the routing snapshot, never from the environment, and `routing.loaded` logs its generation. Admin serves only the public halves, at `GET /signing-keys` and in the startup registration response's `signing_keys`, base64url without padding. Rotation has no tooling yet: the key generation lets an operator add one later, and verifiers refetch an unknown one.
- **Grants.** The proxy's read-only role and the admin role need `SELECT` on `signing_keys`; no other role gets access. Database backups contain the private key, as they contain managed TLS keys. Admin never selects the private column.
- **Fail closed.** A snapshot without a usable key still compiles, so admin and logs keep working; it logs `signing.key_missing` or `signing.key_rejected` at error level on every load. Every request that would be forwarded or call middleware then answers `503 {"message": "The gateway has no signing key"}` without dialing, logged as `signing.key_unavailable` once per 10 s on each worker, even when a pooled connection exists. No connection is ever opened without a hello.
- **Cost.** One ed25519 signature per new upstream connection, none per request. On Linux aarch64 (one worker, shared host) a plain forward costs 11.5 µs of gateway CPU against 11.1 µs before gateway signing and 18.8 µs with per-request signing, and one middleware hop 17.7 µs per request against 17.0 and 37.0; a new upstream connection costs about 14 µs more with its hello. Steady keep-alive traffic opens almost no new connections; a pool refill after more than 500 ms idle, or an origin with more than 64 requests in flight, does ([measurement](research/measurements/2026-12-17-connection-hello.md)).

## Logging and Request Timing

The gateway's [process logger](proxy/src/logging.rs) writes the same logfmt lines as Hero's logger and honors `RUST_LOG`, but from a writer thread behind a 1 MiB queue: a stalled sink blocked a worker under Hero's synchronous logger ([measurement](research/measurements/2026-12-15-log-sink.md)). A full queue drops records and reports the count as `log.records_dropped`. Warnings that can fire on every request (no upstream, upstream failure, IP denial, reserved path) log once per route per 10 s on each worker, and middleware failures once per middleware name, with the count held back. The SDK can use the `log` facade without installing a process logger.

Follow the useful parts of [Kong's access logs](https://developer.konghq.com/plugins/file-log/#log-format-definitions): one completion event per request, request IDs, route and service identity, the selected upstream, and separate latency measurements for the gateway and upstream. Keep the fields compact:

- **Correlation and outcome:** Emit `request.complete` with a gateway-owned request ID, the `correlation-id` value when that plugin set one, protocol, method, the client IP and the TCP peer (`client_ip` and `peer`, equal unless a trusted proxy forwarded the client's address), route, service, caller group, replica priority tier and ID when known, HTTP status, and final gRPC status when available. The outcome is one of `upstream`, `gateway`, `timeout`, `upstream_error`, or `client_gone`. The request ID reaches middleware in the callback and every service in `vanguard-request-id`, so services can log it to join their logs with Vanguard's; other headers carry IDs to clients and upstreams only through `correlation-id`. Distinguish an upstream response from a gateway response, middleware rejection, timeout, or disconnect. A dropped stream still records a terminal outcome.
- **Gateway timing:** Measure `gateway_us` from the point the proxy receives the parsed request head to the start of the first upstream attempt. Include route matching, middleware, and upstream selection; record `middleware_us` separately when invoked. For locally answered requests, stop at local response readiness and omit upstream timings.
- **Upstream and stream timing:** Measure `upstream_ttfb_us` from the start of the final upstream attempt to receipt of upstream response headers; it can include connection setup and request upload, so it is not backend compute time. Record `response_stream_us` from response-header readiness to the last chunk or trailers handed off to the downstream transport, or termination. Record `total_us` from request-head receipt to that same terminal point. Use a monotonic clock; omit phases that did not occur.
- **Operational events:** Log startup and listener bindings, migration outcomes, admin updates and snapshot revisions, upstream health changes and priority-tier fallback, and middleware failures. Use stable error categories. Log retry details only where retries are supported. Keep detailed events filterable by target.

Use an allowlist of log fields. Prefer route names or patterns over raw URLs, and omit query values, bodies, cookies, bearer tokens, and arbitrary header dumps. Count bytes or inspect gRPC status only through normal streaming; do not collect a body or log per chunk. Keep log records and repeated-error aggregation bounded. Use the process log sink by default and leave Hero's synchronous file tee disabled in production. Test for output backpressure on each event loop; if an off-thread logger is needed, use a bounded queue and count dropped records. Evaluate memory and latency with production logging enabled.

## Verification

- Confirm each proxy connection stays on its worker, all workers adopt new routing revisions, and slow proxy requests do not block the admin listener. Verify tonic receives upstream gRPC status trailers over both cleartext HTTP/2 and TLS.
- Verify HTTPS certificate selection for exact, wildcard, and unmatched SNI, certificate reload and rejection of invalid material, and certificate name verification when dialing a replica by IP. Include TLS handshakes and HTTPS streams in the memory and latency measurements.
- Send the same host and path from two caller groups and verify selection of different replica groups. Cover overlapping CIDRs, an unmapped client IP, and a host-independent route accessed by IP. Verify equal-priority balancing, individual address failure, fallback when the preferred tier is exhausted, and recovery back to the preferred tier.
- Verify that registering the same replica ID at a new IP replaces its address, deleting it leaves the service and other replicas intact, and a URL is accepted only with `detect_ip: false`. Verify that non-ULID replica IDs up to 128 characters register and page, that invalid ones store nothing, that a mismatched `Vanguard-Replica-Id` changes nothing, and that removing an instance clears it from every service with one revision.
- Verify repeat registration, rollback, restart from persisted configuration, and rejection of unknown plugins. Verify enabled plugins run in code-defined order and disabled plugins do not run.
- For each built-in plugin, record the Kong reference and verify the selected edge cases through Vanguard's normal request path.
- Verify SDK registration of provided middleware and chains, name ownership and transfer, and that requests reach the upstream once after every middleware in the chain approves. Confirm rejection, callback failure, timeout, and unregistered middleware never reach the upstream, and that callbacks fail over between provider replicas. Cover native gRPC streaming, metadata-only callbacks, chain order, and approved request and response header edits across a chain. Verify that no encoded, stripped, rewritten, or base-path form of the reserved path reaches a replica.
- Verify prefetched bytes arrive once and in order, including incidental body bytes, and that a slow client can send the rest after the upstream has already received the first chunk.
- Verify ordinary Axum layers compose in SDK order, receive state and request context, and can short-circuit with an `IntoResponse` value. Verify that two local layers use one callback and that neither registration nor persisted config contains function or layer metadata. Check that only the SDK's approval response can trigger forwarding.
- Verify auth middleware for bearer rejection, expired or absent browser access cookies, and successful refresh. Confirm replacement cookies reach the caller and consumed credentials do not reach the upstream.
- Verify that a known delay in middleware or an upstream appears in the corresponding timing field, and that gRPC completion uses the final status rather than just the HTTP status. Verify one completion event for normal, rejected, timed-out, and disconnected requests, with credentials absent from the output. Exercise log-sink backpressure without unbounded buffering.
- Measure cold idle, peak, and post-burst RSS under repeated HTTP and gRPC bursts, including slow peers and overload. Pass only if ready idle is at most 8 MB, peak is at most 50 MB, and the first one-second sample after each drain is at most 8 MB.
- Compare release builds with Kong on the same host under equivalent HTTP and gRPC traffic. Measure throughput, p50/p99 latency, and steady-state and peak memory before claiming a gain.

## Decisions Made

- Health checks: three consecutive failures mark an address unhealthy; a TCP probe every 5 s restores it after two successes.
- Middleware: providers are normal services that declare named middleware in their versioned rules; consumers list an ordered chain (decided 2026-12-16). Callbacks are JSON over the provider replica's protocol, dispatched through the balancer, health checks, and pool, with one retry on connect failure.
- Gateway signing (2026-12-16): the key in PostgreSQL, loaded with the snapshot, and `503` per request without a key rather than rejecting the snapshot. A client's `Connection`-listed headers are removed at ingress so nothing a client sends overrides the gateway's result.
- Connection hello replaces per-request signing (2026-12-17). The per-request `Vanguard-Signature` (one ed25519 signature per forward and callback, about 8.5 µs of gateway and 17–20 µs of app CPU each) is replaced by one signed PROXY protocol v2 preamble per new upstream connection, with plain `vanguard-*` headers for per-request facts. Accepted in exchange: no per-request integrity against an on-path attacker that can read and inject, and no confidentiality, on the private network. Written by hand rather than with a PROXY protocol crate: the signature covers the exact preamble bytes and the SDK accepts exactly one TLV, which `ppp` (adds `thiserror` 1) and `proxy-header` do not make simpler.
- One gateway key, connection hellos for origin; network trust for confidentiality (2026-12-16, revised 2026-12-17). The per-binding HMAC secret is removed: it was symmetric, needed a secret per binding, and covered callbacks only. One gateway-wide ed25519 key signs the hello of every callback and upstream connection. The `/_vanguard/` reserved-path guard stays as defense in depth. Encrypting traffic behind Vanguard, for example with upstream mTLS, is future work.
- gRPC-Web: not in the initial release; requests pass through unchanged.
- Release profile: `opt-level = "s"` for the memory targets, at 7–10% single-worker throughput; revisit if throughput per core becomes the constraint.
- ring at `opt-level` 3 in the release profile (2026-12-17): about 30% less time per signature and 20% less per verification, for 49 KB of stripped binary and no measured memory change. Since the connection hello it signs once per new upstream connection.
- Published image: `opt-level` 3 (decided 2026-12-16). In the memory measurement, that build missed the one-second post-burst target by about 0.3 MB.

## Open Decisions

- Which auth service to register first, and whether existing Cosin cookies need to work unchanged.
