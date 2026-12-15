# Middleware Callback Round Trip (2026-12-15)

Measurements for `implement-proxy-end-to-end` task 6.11: what a service middleware binding adds to each request.

## Setup

| Item | Value |
|---|---|
| Revision | `6c00962` |
| rustc | 1.100.0, `aarch64-apple-darwin`, default `release` profile |
| Machine | Apple M4 Pro, 12 cores, macOS (Darwin 27.2.0) |
| Gateway | One worker, `RUST_LOG=warn`, database `vanguard_proxy_bench` |
| Routes | `/plain` without middleware and `/mw` with a binding, both to the same `vanguard-loadgen serve` upstream (256-byte response) |
| Middleware service | `cargo run --release -p vanguard-sdk --example approve`: the SDK callback router with one pass-through Axum layer, on a multi-threaded Tokio runtime, over loopback |
| Binding | Callback `http://127.0.0.1:19100/`, forwarding `authorization`; callback connections are pooled |
| Load | `vanguard-loadgen` sending `authorization: Bearer bench`, with 1 connection (latency) and 32 connections (throughput). 1 s warmup, 5 s measured, three rounds |
| Script | `2026-12-15-middleware.sh` next to this file |

## Results

All runs had zero errors. Values are the mean of three rounds; latency ranges are min–max across rounds in µs.

| Workload | `/plain` | `/mw` |
|---|---|---|
| 1 connection: rps | 16,827 | 10,192 |
| 1 connection: p50 / p99 | 55–56 / 111–137 | 92–94 / 189–210 |
| 32 connections: rps | 42,427 | 26,823 |
| 32 connections: p50 / p99 | 762–767 / 903–918 | 1,206–1,216 / 1,422–1,442 |

- At low concurrency the callback adds about 37 µs at p50 and 70 µs at p99. That covers the signed request, the SDK's verification and layer chain, the decision, and its parsing, all over loopback.
- With the single worker saturated, throughput falls by 37%. If the worker is the bottleneck, that is about 14 µs more gateway work per request (23.6 µs to 37.3 µs). The work is building and signing the metadata JSON, one pooled HTTP/1.1 exchange, and parsing the decision. The middleware service shares the host's cores, so part of the drop may be its own load.
- Gateway RSS after the runs was 20,624 KB, with a peak footprint of 9.9 MB, in line with the forwarding-only runs.
