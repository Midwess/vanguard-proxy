# Rate Limiting Across Workers

## Problem

`rate-limiting` with `policy: local` counts requests in each proxy worker. With more than one worker, a client can pass up to `workers × limit` requests per window on one gateway instance. Kong's `local` policy counts per node instead. The design left open whether Vanguard should divide limits by the worker count (`docs/superpowers/specs/2026-12-15-proxy-pipeline-design.md`, "With multiple workers").

## Verified Facts

- Kong 3.9.5's `local` policy stores counters in the `kong_rate_limiting_counters` shared dictionary, which every nginx worker on a node shares (`kong/plugins/rate-limiting/policies/init.lua:11`, `shm:incr` at line 308). Kong's limit is therefore per node, and several nodes multiply it, as Vanguard instances do.
- Vanguard installs one `RefCell<RateCounters>` per worker world (`proxy/src/plugins/mod.rs:101`, called from `proxy/src/routing/mod.rs:27`). Counters are keyed by plugin ID and survive routing reloads, but workers never see each other's counts.
- Workers accept from clones of one listening socket (`proxy/src/worker.rs:46`). The kernel picks the worker for each new connection, so new connections from one client are not pinned to a worker. A keep-alive or h2 connection stays on the worker that accepted it.
- Since `proxy-workers-per-core`, the default is one worker per available CPU, at most 32 (`VANGUARD_PROXY_WORKERS` unset, the same as `auto`; `libs/config/src/proxy.rs`). Per-worker counting is therefore the default case on any host with more than one CPU: one instance allows up to `workers × limit` per window. `VANGUARD_PROXY_WORKERS=1` restores exact per-instance limits, where Vanguard and Kong agree.
- Hero at `1eef470` configures no rate-limiting plugin, so no current consumer depends on exact per-instance limits.

## Options

1. **Keep per-worker counts (current).** No cross-thread work on the request path. A client gets between `limit` and `workers × limit` per window, depending on how its connections spread. Users who need exact limits run one worker per instance, at the cost of one core per instance.
2. **Divide each limit by the worker count, rounding up.** Matches Kong on average when connections spread evenly. A client on a single keep-alive or h2 connection only gets `ceil(limit / workers)`, which is stricter than Kong. Limits below the worker count round up to 1 per worker and stay loose.
3. **Shared per-instance counters.** Exact Kong semantics. It needs cross-thread state, which AGENTS.md allows only after measuring contention and specifying ownership. One example is sharded atomic counters keyed by `(plugin, identifier, window)`; another is a counter thread with batched increments.
4. **Steer connections by client address** (Linux `SO_REUSEPORT` with a BPF steering program). It makes `limit_by: ip` exact without shared state, but it does nothing for `header`, `path`, or `service` keys and is not portable.

## Open Questions

- Will a consumer need per-instance limits with more than one worker? Until one does, option 1 holds, the difference is documented in `vanguard_plugins::rate_limiting`, and `VANGUARD_PROXY_WORKERS=1` is the workaround.
- If one does, how much does option 3 cost on the request path at 8 to 32 workers on Linux, compared with option 1, under many distinct identifiers and under one hot identifier?

## Next Useful Investigation

When a consumer needs exact per-instance limits, prototype option 3 with sharded atomics behind the existing `RateCounters` interface. Measure p50/p99 latency and throughput with a release build on Linux at 1, 8, and 32 workers, for both a hot key and 10k distinct client IPs, against option 1 on the same workload. Keep option 1 if the difference is within run-to-run variation, and adopt option 3 only with a measured, acceptable cost.

## Acceptance

Remove this note when the decision is recorded in the change's `design.md`, either per-worker counts as a documented difference or a measured shared design, and the plugin's docs and tests match it.
