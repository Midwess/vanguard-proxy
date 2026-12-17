# Connection Spread Across Workers

## Problem

Since `proxy-workers-per-core`, a gateway starts one worker per CPU. A connection stays on the worker that accepted it, and with few long-lived connections the workers do not share them evenly: some saturate while others serve nothing. More workers then add memory (about 0.2 MB each at rest) without adding throughput.

## Verified Facts

- Every worker accepts from a clone of one listening socket (`proxy/src/worker.rs`, `Workers::start`) and keeps accepting while connections are queued and it is under its share of the connection budget (`libs/connection/src/listener.rs`, `serve_from`). The kernel wakes the waiting workers and the first one to run takes what is queued.
- `research/measurements/2026-12-17-cost-budget.md`, "Scaling" (Linux aarch64, release, 6 runs of each case): with 16 h2c connections, 2 to 6 of 8 workers served no request in every run, and 1 or 2 of 4 workers in several runs. With 64 HTTP/1.1 connections and 8 workers, the least busy worker used 0–60% of a core while the busiest used 84–96%.
- The per-worker share of the instance's connection limit (`VANGUARD_MAX_CONNECTIONS`, 1,024 by default, divided by the worker count; `proxy/src/worker.rs`, `worker_share`) bounds the imbalance once connections exceed a worker's share, for example 128 per worker at 8 workers, 32 at 32. A worker at its share stops accepting, so the others take the queued connections and the instance still reaches its whole limit. Until 2026-12-17 the budget was 128 per listener, 16 per worker at 8 workers.
- Kong (nginx) has the same accept pattern by default and offers `reuseport` on its listen directives to let the kernel spread new connections.

## Open Questions

- What do the deployed callers look like: many short HTTP/1.1 connections (spread well enough) or a few long-lived h2 connections from an edge balancer or SDK clients (`GatewayChannel`, `GatewayHttp`) that pin all traffic to a few workers?
- Which fix keeps the request single-hop: `SO_REUSEPORT` with one socket per worker (Linux hashes the 4-tuple, which spreads many connections but not a handful; a worker that stops leaves its queue behind), or one acceptor that hands accepted sockets to workers round-robin (one cross-thread handoff per connection, none per request)?

## Next Useful Investigation

Count connections per worker in production-like traffic first (a debug counter per worker, logged with `gateway.workers`). If a few connections carry most requests, prototype round-robin handoff of accepted sockets and `SO_REUSEPORT` per worker on Linux, and measure with `2026-12-17-cost-budget.sh scaling` (16 h2c connections, 4 and 8 workers): worker CPU split, throughput, CPU per request and accept latency, against the shared socket.
