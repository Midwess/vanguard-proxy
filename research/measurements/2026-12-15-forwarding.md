# Forwarding Path (2026-12-15)

Measurements for `implement-proxy-end-to-end` task 2.15: the gateway forwarding to a local upstream, compared with the load generator talking to that upstream directly.

## Setup

| Item | Value |
|---|---|
| Revision | `00ca856` plus the pool change in this commit |
| rustc | 1.100.0, `aarch64-apple-darwin`, default `release` profile |
| Machine | Apple M4 Pro, 12 cores, macOS (Darwin 27.2.0) |
| Gateway | 1 worker (`VANGUARD_PROXY_WORKERS` default), admin enabled, `RUST_LOG=warn`, dedicated `vanguard_proxy_bench` database |
| Upstream | `vanguard-loadgen serve` (multi-threaded Hyper, HTTP/1.1 and h2c), 256-byte response, drains request bodies |
| Routes | `/fwd` → one `http://127.0.0.1:19000/` replica (HTTP/1.1); `/grpc` → one `grpc://127.0.0.1:19000/` replica (h2c) |
| Load | `tools/loadgen` on the same host: HTTP/1.1 32 connections; h2c 4 connections × 8 streams; 1 s warmup, 5 s measured; three rounds alternating direct and gateway |

Load generator, gateway, and upstream share the host's cores.

## Results

| Workload | Direct (rps; p50 / p99 / p99.9 µs) | Through gateway (rps; p50 / p99 / p99.9 µs) |
|---|---|---|
| HTTP/1.1 | 78,286 (391 / 767 / 3,329); 87,379 (360 / 527 / 661); 74,241 (410 / 927 / 2,182) | 39,043 (794 / 1,512 / 3,459); 40,682 (789 / 1,022 / 1,240); 40,461 (791 / 1,132 / 1,415) |
| h2c | 116,191 (267 / 572 / 1,096); 103,012 (283 / 925 / 2,624); 113,115 (279 / 483 / 764) | 60,060 (510 / 1,010 / 1,459); 47,466 (591 / 1,689 / 4,699); 65,309 (476 / 858 / 1,144) |

All gateway requests answered `200` with no errors. In this closed-loop test the single worker saturates: throughput is roughly half of direct, and p50 latency roughly doubles.

| Memory (macOS) | Value |
|---|---|
| Ready RSS (after registering both services) | 13,520 KB |
| Maximum RSS / peak memory footprint | 18,939,904 bytes / 8,323,528 bytes |
| RSS 1 s and 3 s after the last burst | 18,288 KB, 18,288 KB |

RSS does not fall after the burst; see `research/measurements/2026-12-15-memory.md (resolved in 7.2)`.

## Findings Fixed During the Measurement

- The first run kept at most 16 idle HTTP/1.1 connections per origin. With 32 concurrent requests, about half the upstream connections were closed and reopened every cycle, which filled TIME_WAIT and exhausted local ports; connects failed, health marked the upstream unhealthy, and requests got `503`. The pool now keeps up to 64 idle connections per origin and 256 in total (still trimmed about 1 s after load falls), and `AddrNotAvailable` no longer counts against upstream health.
- An earlier run hit catch-all routes left in the shared test database and measured only local `503`s; measurements now use a dedicated database. The same run showed `proxy.no_upstream` logging once per request; task 4.5 bounds repeated warnings.
