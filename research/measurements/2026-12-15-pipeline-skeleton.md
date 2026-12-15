# Pipeline Skeleton Verification (2026-12-15)

Measurements for `implement-proxy-end-to-end` task 1.13: phases, plugin storage, `correlation-id`, `request-size-limiting`, and the completion observer. Forwarding does not exist yet, so every matched request is answered locally with `503`.

## Setup

| Item | Value |
|---|---|
| Previous build | `1d91485` (route matching, `TCP_NODELAY`; matched routes answer an empty `503`) |
| This build | `afd8e33` (phases; matched routes answer a JSON `503` with `content-type`) |
| rustc | 1.100.0, default `release` profile |
| macOS host | Apple M4 Pro, 12 cores, macOS (Darwin 27.2.0) |
| Linux runs | `aarch64-unknown-linux-gnu` (glibc 2.36) built with `zig cc`, in `debian:bookworm-slim` under mocker on the same host |
| Gateway | 1 worker, `RUST_LOG=warn`, PostgreSQL 18 container |
| Load | `tools/loadgen` on the macOS host; 1 s warmup, 5 s measured (8 s for memory bursts) |

## Throughput and Latency (macOS, alternating builds)

Same host, builds alternated in three rounds. Only round 1 of the current build ran with no plugins: a script error left `correlation-id` enabled on the route for the current build's later "no plugin" runs, so those are listed with the plugin runs.

| Build and route plugins | HTTP/1.1, 32 connections (rps; p50/p99 µs) | h2c, 4 × 8 streams (rps; p50/p99 µs) |
|---|---|---|
| `1d91485` | 105,144; 102,242; 98,805 (p50 311–342; p99 426–479) | 205,813; 204,708; 206,971 (p50 147–149; p99 289–322) |
| `afd8e33`, none | 89,594 (p50 357; p99 452) | 170,120 (p50 178; p99 387) |
| `afd8e33`, `correlation-id` | 88,364; 85,461; 88,535; 83,000; 87,551 (p50 357–369; p99 439–810) | 164,104; 160,901; 168,567; 157,054; 167,784 (p50 178–195; p99 317–392) |

The current build answers local responses about 15% (HTTP/1.1) to 18% (h2c) slower than the previous build. Enabling `correlation-id` costs within run-to-run variation. The workloads are not byte-identical: the current `503` carries a 33-byte JSON body and a `content-type` header.

A 4 s `sample` of the worker under HTTP/1.1 load attributes about 78% of worker samples to `writev` and `recvfrom`; user time is spread across Hyper's encoder and parser, SEC event matching and dispatch (five dispatches per request instead of one), handler closures, `HeaderMap` work, and allocation. See `research/hard-problems/pipeline-dispatch-overhead.md`.

## Memory (Linux)

| Configuration | Ready idle | Peak (`VmHWM`) | 1 s after burst drains |
|---|---|---|---|
| Proxy and admin | RSS 8,716 kB; PSS 8,014 kB; anonymous 932 kB (9,292 kB after admin requests) | 10,688 kB | RSS 10,688 kB; PSS 9,813 kB |
| Proxy only (`VANGUARD_ADMIN_ENABLED=false`) | RSS 7,760 kB; PSS 6,945 kB; anonymous 808 kB | 9,080 kB | RSS 9,080 kB; PSS 8,250 kB; anonymous 2,000 kB |

Bursts: HTTP/1.1 with 64 connections for 8 s, then h2c with 8 connections × 16 streams for 8 s, through the container's published port.

Against design.md's targets: proxy-only ready idle passes (≤ 8 MB); peak passes by a wide margin (≤ 50 MB); the post-drain sample fails (9.1 MB proxy-only, 10.7 MB with admin). Most idle RSS is file-backed binary text (about 7 MB); the post-burst growth is anonymous memory the allocator kept.

## Correctness Checks

- `cargo test --workspace -- --include-ignored`: 77 passed, 0 failed (PostgreSQL 18 test database).
- Migrations applied to a fresh database; PostgreSQL and admin tests pass on it.
- The real-listener test passed 40 consecutive runs after recording completions for requests dropped before their first poll (3 of 30 runs failed before the fix).
- SEC `Flow` tests pass under Miri (nightly 2026-12-14).
