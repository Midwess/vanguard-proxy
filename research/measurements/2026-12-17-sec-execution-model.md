# SEC Execution Model for Proxy Workers (2026-12-17)

Decision record for `proxy-workers-per-core`: should Vanguard's request pipeline move from thread-per-core (one OS thread per worker, each with a current-thread Tokio runtime and its own local SEC) to Osant's SEC `Threaded` model (SEC-owned executor threads sized to the CPU count, one hop from caller to executor)? The same five-event pipeline was run under three execution models. **Decision: keep thread-per-core**, and take only Osant's default sizing (one worker per CPU).

**Read the caveat first.** The host was busy for the whole run (1-minute load average 8.3 to 15.2, a virtual machine and builds alongside), and the load generator ran on the same host. The model is a pipeline of five light handlers behind a minimal Hyper server, not the gateway: no routing, upstream or plugins. The `Threaded` variants use `Orchestrator::with_threads` with its default settings. Throughput varies by up to 2x between rounds of the same variant; CPU time per request is the stable measure, and it carries the conclusion.

## Setup

| Item | Value |
|---|---|
| Source | `2026-12-17-sec-execution-model.rs` (the server), `2026-12-17-sec-execution-model.toml` (its manifest), `2026-12-17-sec-execution-model.py` (the runner), next to this file |
| SEC | Osant `crates/sec` at `7a99627` for every variant, so the comparison is between execution models, not SEC revisions |
| Build | rustc 1.100.0, `aarch64-apple-darwin`, release with fat LTO, one codegen unit, `opt-level = "s"` (Vanguard's release profile) |
| Machine | Apple M4 Pro, 12 cores, 48 GB, macOS (Darwin 27.2.0), shared as described above |
| Pipeline | Every request dispatches five events (route, access, balance, response, log); each event runs one handler doing 64 xorshift rounds on per-request state, then a 256-byte response |
| Load | `vanguard-loadgen` (release, `opt-level` 3), HTTP/1.1, 32 connections, 1 s warmup, 5 s measured; three rounds, the six variants rotated each round |
| CPU | Server process `ps` cputime over the measured 5 s, divided by the requests answered in it |

## Variants

| Variant | Threads | Where a request runs |
|---|---|---|
| `local xN` | N worker threads, each a current-thread runtime with its own `Orchestrator::new` and `World` | Accepted, dispatched and answered on one thread (Vanguard today) |
| `sec xN` | `Orchestrator::with_threads(N)`; connections pinned to SEC threads with `run_local` | The connection runs on a SEC thread; events dispatch through the `Threaded` scheduler with `SharedComponents` |
| `hop Nio+Nsec` | N multi-thread Tokio I/O threads plus `with_threads(N)` | Connections on Tokio; every event hops to a SEC thread and back (Osant's caller-to-executor shape) |

## Results

Rounds 1, 2, 3; the median in bold. CPU is microseconds of server CPU per request.

| Variant | CPU µs/request | rps | p50 µs | p99 µs |
|---|---|---|---|---|
| `local x1` | 21.5, 20.7, 17.1 (**20.7**) | 27,377; 36,100; 55,737 | 756, 705, 529 | 7,494; 3,749; 1,239 |
| `sec x1` | 21.3, 24.1, 19.1 (**21.3**) | 46,429; 40,393; 51,619 | 709, 807, 628 | 1,065; 1,626; 969 |
| `hop 1io+1sec` | 37.7, 36.0, 33.5 (**36.0**) | 41,480; 44,387; 47,714 | 748, 718, 666 | 1,209; 1,029; 956 |
| `local x4` | 28.1, 29.5, 23.8 (**28.1**) | 52,719; 42,232; 61,425 | 604, 635, 505 | 929; 3,225; 734 |
| `sec x4` | 68.6, 66.3, 67.9 (**67.9**) | 43,010; 37,648; 44,970 | 718, 764, 649 | 1,332; 2,434; 1,727 |
| `hop 4io+4sec` | 91.3, 83.5, 107.4 (**91.3**) | 39,913; 32,630; 42,859 | 755, 895, 703 | 1,591; 2,305; 1,521 |

- At one thread, thread-per-core and SEC-owned connections cost the same CPU per request (20.7 against 21.3 µs median; the ranges overlap). The extra hop costs 75% more (36.0 µs).
- At four threads, thread-per-core costs 28.1 µs per request; `Threaded` with SEC owning the connections costs 2.4 times as much (67.9 µs) and the hop model 3.2 times (91.3 µs). The ranges do not overlap. The `Threaded` variants do not reach higher throughput for that CPU: the load generator, on the same host, limits all three at four threads.
- `local x1`'s rounds 1 and 2 ran at the highest load averages; its throughput and p99 spread reflect that rather than the model.

## Osant's Own Diagnostic

`libs/sec/examples/threaded.rs` (identical in Osant at `7a99627`) times complete events from an external caller, 1,000 samples after 100 warmup events per cell, eight repetitions; `0` workers is local dispatch (`Orchestrator::new`), otherwise `with_threads(workers)`. Median of the eight p50 values (range in brackets):

| Event | Local | 1 thread | 2 threads | 4 threads |
|---|---|---|---|---|
| One light handler | 83 ns (42–83) | 28.4 µs (9.8–50.7) | 35.5 µs (13.5–48.7) | 32.1 µs (20.3–44.9) |
| Four light handlers in `parallel` | 167 ns (125–209) | 31.9 µs (13.7–41.0) | 40.6 µs (18.3–44.0) | 53.9 µs (31.2–61.0) |
| Four handlers of 32,768 rounds in `parallel` | 437 µs (336–439) | 487 µs (385–497) | 286 µs (215–358) | 203 µs (132–235) |

A light dispatch takes 0.08–0.17 µs locally against 28–54 µs through the threaded scheduler. `Threaded` wins only when one event carries several heavy independent handlers (the last row: 2.1x faster at four threads). A gateway request is the opposite: several events with light handlers each, so every event would pay the cross-thread wakeup.

## Decision

- Keep thread-per-core: one proxy worker is one OS thread with its own current-thread runtime and local SEC, and a request never leaves the thread that accepted its connection.
- Take Osant's default sizing only: with `VANGUARD_PROXY_WORKERS` unset, start one worker per available CPU, at most 32 (`proxy-workers-per-core`). What that costs per worker is measured in `2026-12-17-cost-budget.md`.
- Revisit `Threaded` only for a handler that does heavy, independent work per event (for example, several expensive checks per request that could run in parallel), and measure it on the gateway, not this model.
