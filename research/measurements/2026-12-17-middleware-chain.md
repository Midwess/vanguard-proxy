# Named Middleware Chain (2026-12-17)

Measurements for `named-middleware` tasks 10.1 and 10.2: what each named middleware in a chain adds to a request, and plain forwarding with the reserved-path guard, against the previous build.

**Read the caveat first.** The host was shared with a virtual machine using about 2 to 4 cores, and other builds, for the whole session (1-minute load average 5.5 to 10.9 at the start of the rounds). Round 3 lost 30–80% of its throughput on every build, and the 32-connection numbers vary by up to 2× between rounds. The 1-connection latencies of rounds 1 and 2 are stable enough to read; the saturation numbers are not. Repeat the script on a quiet host before quoting throughput.

## Setup

| Item | Value |
|---|---|
| Builds | Named middleware: `82825e9`. Previous build: `31281dd` (service-versioning, single HMAC-signed binding per service). Guard variant: `07de6af` with `is_reserved` normalizing every path (no fast path); otherwise the same request path as `82825e9` |
| rustc | 1.100.0, `aarch64-apple-darwin`, the workspace `release` profile (fat LTO, one codegen unit, `opt-level = "s"`); the load generator at `opt-level` 3 |
| Machine | Apple M4 Pro, 12 cores, macOS (Darwin 27.2.0), shared as described above |
| Gateway | One worker, `RUST_LOG=warn`, its own database per build on the test PostgreSQL 18.1 cluster |
| Routes (named) | Consumer `bench`: `/plain` (chain off), `/mw1`, `/mw2`, `/mw4` (chains of 1, 2 and 4 names), all to one `vanguard-loadgen serve` replica (256-byte response) |
| Provider (named) | Service `bench-mw` provides `m1` to `m4`, each at `/_vanguard/middleware/approve` with `forward_headers: [authorization]`, served by one replica: `cargo run --release -p vanguard-sdk --example approve` (one pass-through Axum layer, multi-threaded Tokio) |
| Routes (previous) | `/plain` on `bench`; `/mw1` on `bench-mw`, whose binding calls the previous `approve` example at `/` with an HMAC secret |
| Load | `vanguard-loadgen` sending `authorization: Bearer bench`, 1 connection (latency) and 32 connections (throughput), 1 s warmup and 5 s measured; three rounds, the three builds alternating round by round (`ROUNDS=1`) |
| Script | `2026-12-17-middleware-chain.sh` next to this file |

## Results

All runs had zero errors. Each cell lists rounds 1, 2, 3. Latency in µs.

**1 connection**

| Route | Previous build: rps (p50 / p99) | Named middleware: rps (p50 / p99) | Guard without fast path: rps (p50 / p99) |
|---|---|---|---|
| `/plain` | 15,916 (55 / 169); 17,927 (53 / 118); 17,045 (55 / 119) | 17,135 (54 / 123); 17,380 (53 / 125); 12,336 (77 / 148) | 17,163 (54 / 133); 16,139 (58 / 129); 12,124 (79 / 151) |
| 1 middleware | 10,553 (89 / 194); 10,621 (89 / 189); 5,978 (156 / 322) | 10,711 (88 / 178); 9,503 (100 / 200); 7,107 (135 / 251) | 10,997 (87 / 172); 9,749 (97 / 201); 7,125 (135 / 241) |
| 2 middleware | – | 7,822 (119 / 232); 6,547 (144 / 276); 5,131 (186 / 352) | 8,231 (115 / 236); 7,253 (130 / 257); 1,231 (438 / 8,215) |
| 4 middleware | – | 5,327 (173 / 383); 2,829 (328 / 742); 3,277 (286 / 594) | 5,495 (174 / 323); 4,770 (198 / 377); 1,152 (641 / 5,119) |

**32 connections** (unreliable on this host)

| Route | Previous build: rps | Named middleware: rps | Guard without fast path: rps |
|---|---|---|---|
| `/plain` | 41,617; 38,525; 25,789 | 41,712; 30,619; 25,518 | 37,889; 32,092; 11,031 |
| 1 middleware | 26,059; 19,825; 16,013 | 24,723; 20,017; 16,167 | 18,303; 20,870; 11,052 |
| 2 middleware | – | 15,685; 14,823; 8,770 | 16,819; 15,056; 10,145 |
| 4 middleware | – | 10,246; 9,816; 3,730 | 11,117; 9,991; 4,871 |

**Memory** (gateway, after each run): RSS 16.6 MB for the previous build and 16.1–16.5 MB for named middleware; macOS peak memory footprint 8.3 MB and 8.4–8.5 MB. The named runs served four routes instead of two, so the footprints are not a like-for-like comparison.

## What the data supports

- **One middleware costs what a binding cost.** In rounds 1 and 2, `/plain` sits at 53–58 µs p50 on every build, and one middleware at 87–100 µs; for named middleware that is 34 µs (round 1) and 47 µs (round 2) more, against 34–36 µs for the previous build's HMAC-signed binding in the same rounds, and 37 µs on 2026-12-15. Dispatching through the balancer, health and the address cursors adds no visible latency.
- **Each further middleware adds about one more round trip.** In the least disturbed round 1, p50 is 54, 88, 119 and 173 µs for chains of 0, 1, 2 and 4: about 34, 31, then 27 µs per middleware. The guard variant's rounds 1 and 2 agree (33, 28, 30 µs and 39, 33, 34 µs). The callbacks are sequential, so a chain of N costs roughly N round trips, as expected.
- **No regression on routes without middleware.** `/plain` at 1 connection: 53–54 µs p50 for named middleware against 53–55 µs before, in rounds 1 and 2. Round 1 at 32 connections: 41,712 rps against 41,617. The `Access` handler fetching three more resources and the guard on every forwarded path are not visible here; a difference smaller than the host's noise cannot be ruled out.
- **Throughput at saturation** cannot be read from these runs. Round 1's 32-connection numbers (41.7k, 24.7k, 15.7k and 10.2k rps for chains of 0, 1, 2 and 4) would put the gateway's own work at about 24, 40, 64 and 98 µs per request if the worker were the bottleneck, but the provider and the load generator share the cores, and rounds 2 and 3 disagree by up to 2×.

## Reserved-path guard (task 10.2)

At the HTTP level, the guard with and without its fast path is indistinguishable here: `/plain` at 1 connection is 54 vs 54 µs p50 in round 1 and 53 vs 58 µs in round 2, within the spread between rounds.

A per-call timing of `is_reserved` alone (same source, `opt-level = "s"`, fat LTO, the system allocator, five samples of 2,000,000 calls over five ordinary paths with and without a base path): the fast path takes 42–47 ns per call and allocates nothing; normalizing every path takes 169–183 ns and three allocations (the decoded bytes, the segment list and the normalized path). Both are under 1% of the roughly 24 µs of gateway work per forwarded request.

Decision: keep the fast path. The difference is below what the HTTP workload resolves, so the "keep the simpler code" rule would allow dropping it; it stays because task 1.1 requires ordinary paths to be checked without allocating, it removes three allocations per forwarded request from the hot path, and it is about ten lines. Revisit with a quiet-host run if the guard's code needs to change.
