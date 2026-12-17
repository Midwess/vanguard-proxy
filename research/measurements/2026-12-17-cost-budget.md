# Cost Budget per Path, Worker, Route and Connection (2026-12-17)

Reference record for `proxy-workers-per-core` tasks 2.1 to 2.4: what each part of the gateway costs in memory and CPU on Linux, for `gateway-0.2.0` (all six changes) against the branch start `aaa0411`. Future changes compare against this table. The priority is memory: less memory per instance lets more proxy instances run per machine.

**Read the caveats first.**

- **Shared host.** The measurements ran in a Linux container on a developer Mac that also ran an x86_64 virtual machine (about one core busy) and an IDE. The host's 1-minute load average, which includes the container's own load, was 1.8–16.5 over the session (median per phase 3.6–8.6; logged every 5 s next to the results). Builds alternate within every round and the spread is reported, so drift hits both alike. One window in the path runs (2026-12-16 19:58:25–19:59:14 UTC) overlapped a compile of mine and its measurements are excluded (`COST_EXCLUDE` in the script); the affected cells have two rounds instead of three.
- **Load generator on the same host.** `vanguard-loadgen` and the upstream ran in the same container. At one worker the gateway is the bottleneck (its process uses 1.00 core in every saturated run while the load generator uses 0.35–0.7). From four workers up the whole host is: gateway, load generator and upstream together use 7–9 of the 12 cores, so saturated throughput at 4 and 8 workers measures the machine, not the gateway. CPU microseconds per request (gateway process CPU time over requests answered) is the robust metric; it is reported for every path.
- **Not the deployment image.** These are the workspace `release` profile (fat LTO, one codegen unit, `opt-level = "s"`, ring at `opt-level` 3, symbols kept). The published image builds with `opt-level` 3 and stripped symbols (`Dockerfile`), which is faster and has more file-backed pages; it was not measured here.

## Setup

| Item | Value |
|---|---|
| Builds | `base` = `aaa0411` (branch start), built in a separate worktree; `new` = `4c9ff5e` (this change's default, every 0.2.0 change); `new-s` = `new` with `--config 'profile.release.package.ring.opt-level="s"'` |
| Toolchain | rustc 1.100.0, `--target aarch64-unknown-linux-gnu`, cross-compiled on macOS with zig 0.15.2 as C compiler, archiver and linker (glibc 2.36) |
| Machine | Apple M4 Pro (12 cores: 8 performance, 4 efficiency), 48 GB, macOS 27.2 (Darwin 27.2.0), shared as above |
| Runtime | `rust:1.100-bookworm` (Debian 12, glibc 2.36) in Apple `container` 1.6.0, Linux 6.18.35, 12 vCPUs, 4 GB; PostgreSQL 18.1 on the host (reached through a TCP relay), one database per revision |
| Gateway | Proxy only (`VANGUARD_ADMIN_ENABLED=false`; a separate admin-enabled process of the same build takes registrations), `RUST_LOG=warn`, `VANGUARD_PROXY_WORKERS` set per case. `new` runs with `VANGUARD_TRUSTED_IPS=127.0.0.1,127.0.0.2` in the memory phases, so every new piece of state is counted: signing key, middleware chains, trusted proxy list |
| Configuration | `bench` (`/plain`; `/all` with all seven plugins; `/mw1`, `/mw2`, `/mw4` with chains of 1, 2 and 4 named middleware on `new`), `bench-grpc` (`/grpc`, `grpc://` replica), `bench-based` (`/based`, replica URL with base path `/base/`), `bench-slow` (`/slow`, upstream holding every response 200 ms). Every route listens on `proxy` and `proxy_tls`. Middleware provider: the SDK's `approve` example of `new`, verifying every callback |
| Upstream and load | `vanguard-loadgen` (`opt-level` 3): `serve --body-bytes 256` as the upstream; the client with `authorization` and `origin` headers on every request. Every load run is a 1 s warmup run, then 5 s measured without warmup, so CPU time and request counts cover the same window |
| Memory | `/proc/<pid>/status` (`VmRSS`, `RssAnon`, `RssFile`, `VmHWM`) and `smaps_rollup` (`Pss`, `Pss_Anon`, `Pss_File`) |
| CPU | Sum of every gateway thread's `schedstat` run time (ns) over the measured run; per thread for the worker split |
| Scripts | `2026-12-17-cost-budget.py` (runs inside Linux; `summarize` prints every table below from `results.jsonl`) and `2026-12-17-cost-budget.sh` (starts the container, logs the host load) next to this file. `vanguard-loadgen --hold SECONDS` (added for this record) opens idle keep-alive connections |

Rounds: three per phase, builds alternating and rotating their order each round. Values are `median (min–max)` over the rounds; KB is 1,024 bytes.

## Budget

`new` is `gateway-0.2.0` with this change. RSS counts the binary's file-backed pages; PSS splits shared pages between processes.

| Cost | `new` | `aaa0411` | Basis |
|---|---|---|---|
| Ready idle, one worker, small configuration | 9.03 MB RSS (8.06 MB PSS): 1.47 MB anonymous, 7.56 MB file-backed | 8.31 MB (1.38 / 6.94) | Idle, ready |
| Each additional worker, ready | +0.20 MB | +0.19 MB | Idle, slope over 1–32 workers |
| **Each additional worker, after traffic** | **+0.43 MB** (0.45 over 1–8) | +0.42 MB (0.45) | Idle, 3 s after a load that reached every worker; burst, 8 s after drain at 1 vs 4 workers: +0.50 MB (`aaa0411` +0.61) |
| Each route (one service, one route, one replica) | about 1.3 KB, the same at 1 and 4 workers | about 1.4–1.5 KB | Routes, 100 to 10,000 |
| Startup with 10,000 routes | 0.17 s (0.16–0.18) | 0.11 s | Routes |
| Each idle keep-alive client connection | HTTP/1.1 29.7 KB, h2c 28.1 KB, HTTPS 36.5 KB | 30.1, 28.6, 35.8 KB | Connections, slope over 0–128 |
| Client connections per listener | 128 per instance, divided among its workers | 128 | `http::MAX_CONNECTIONS`; 200 opened at once, 128 answered |
| Peak through the 2026-12-15 burst | 19.3 MB (1 worker), 19.7 MB (4) | 18.4, 18.8 MB | Burst |
| 1 s after the burst drains | 15.1 MB (1 worker), 17.0 MB (4) | 16.1, 18.3 MB | Burst; the 8 MB target is missed by both, see below |
| 8 s after the burst drains | 11.4 MB (1 worker), 12.9 MB (4) | 10.4, 12.2 MB | Burst |
| Each further instance of the same binary on one kernel | 3.65 MB PSS (2.13 MB anonymous) with four instances | 3.40 MB (2.04) | Instances |
| CPU per forwarded HTTP/1.1 request, one worker | 18.45 µs | 9.87 µs | Paths, 32 connections |
| CPU per local `404` | 4.20 µs | 4.01 µs | Paths, 32 connections |
| CPU per named middleware in a chain | about 16.5 µs | (no named middleware) | Paths, chains of 1, 2, 4 |

The per-worker allowance for the "Bounded Connection Pools" requirement is therefore **0.5 MB per additional worker** (the after-traffic slope, 0.43–0.45 MB, rounded up; the 8 s post-burst slope from 1 to 4 workers is 0.50 MB). At the default on a 4-CPU container that is about 1.5 MB more than one worker; on 32 CPUs, about 15.5 MB more. `VANGUARD_PROXY_WORKERS=1` keeps the single-worker footprint.

## Memory (2.1)

### Workers

Idle gateway, small configuration, no TLS. `ready` is 3 s after the first route answers; `after traffic` is 3 s after a 2 s load of 128 HTTP/1.1 connections, which every worker accepts some of (the connection budget is divided). KB.

| Workers | `new` ready RSS | `new` ready PSS | `new` after traffic RSS | `new` after traffic anonymous | `aaa0411` ready RSS | `aaa0411` after traffic RSS |
|---|---|---|---|---|---|---|
| 1 | 9,028 (8,992–9,032) | 8,055 | 10,288 (10,172–10,304) | 2,724 | 8,312 (8,288–8,324) | 9,644 (9,492–9,660) |
| 2 | 9,216 (9,212–9,228) | 8,245 | 10,776 (10,756–10,832) | 3,212 | 8,508 (8,504–8,524) | 10,128 (10,116–10,160) |
| 4 | 9,644 (9,640–9,648) | 8,671 | 11,788 (11,724–11,836) | 4,224 | 8,900 (8,896–8,916) | 10,992 (10,988–11,100) |
| 8 | 10,432 (10,356–10,436) | 9,459 | 13,388 (13,336–13,492) | 5,832 | 9,672 (9,668–9,676) | 12,796 (12,684–12,876) |
| 16 | 12,036 (12,032–12,048) | 11,063 | 16,872 (16,776–16,932) | 9,308 | 11,252 (11,240–11,252) | 16,124 (15,824–16,132) |
| 32 | 15,280 (15,280–15,292) | 14,319 | 23,696 (23,056–23,796) | 16,132 | 14,404 (14,396–14,428) | 22,284 (22,272–23,108) |

- A worker costs about 200 KB at rest (thread stack pages touched, a current-thread runtime, its SEC world and plugin and pool state) and about 430 KB once it has served traffic (buffers and per-worker caches it keeps). Workers allocate from one shared jemalloc arena (Hero's `lean` profile), so an idle worker does not hold a private arena.
- The file-backed part (7.56 MB `new`, 6.94 MB `aaa0411`) does not grow with workers. It is most of the ready idle memory, and it is shared between processes (below).
- Startup to the first answered request is 0.06–0.11 s at every worker count.
- The cost per worker did not change in this branch (slopes within 10 KB of `aaa0411`).

### Instances on one kernel

One-worker gateways from the same binary, 3 s after 1 s of 32-connection load each. PSS per instance, KB.

| Instances | `new` PSS | `new` anonymous | `new` file share | `aaa0411` PSS |
|---|---|---|---|---|
| 1 | 8,663 (8,651–8,703) | 2,104 | 6,591 | 8,020 |
| 2 | 5,536 (5,028–6,017) | 2,138 | 3,394 | 5,163 |
| 4 | 3,651 (3,610–4,614) | 2,134 | 1,513 | 3,400 |

The binary's pages are shared, so on one kernel each further instance costs about its anonymous memory, 2.1 MB here. Whether instances share them in deployment depends on the platform: separate virtual machines do not.

### Routes

Each route is one service with one route and one replica (`r00001` …), registered through admin; the gateway starts with them in its first snapshot. KB.

| Routes | `new`, 1 worker, ready | `new`, 1 worker, after traffic | `new`, 4 workers, after traffic | `aaa0411`, 1 worker, after traffic | `aaa0411`, 4 workers, after traffic |
|---|---|---|---|---|---|
| 100 | 9,628 | 10,756 | 12,316 | 9,744 | 11,208 |
| 1,000 | 13,076 | 13,540 | 15,016 | 11,556 | 13,284 |
| 10,000 | 22,896 (22,532–25,244) | 23,460 (23,016–25,816) | 24,656 (24,380–27,352) | 25,068 (23,244–26,100) | 24,392 (24,224–27,148) |

- Anonymous memory grows by about 1.3 KB per route on `new` (1.31 KB at one worker, 1.29 KB at four) and 1.4–1.5 KB on `aaa0411`. The slope is the same at one and four workers: workers share one `Arc<Snapshot>`, they do not copy it.
- The 1,000-route row differs between the builds by more than the slope predicts (13.1 against 10.8 MB ready) while the 10,000-route rows overlap; allocator placement after the snapshot load varies by up to 3 MB at 10,000 routes (see the ranges). Read per-route costs from the slope, not one row.
- Registering 10,000 services took 55 s (`new`, one startup registration each) and 62 s (`aaa0411`, two requests each) with eight concurrent clients.

### Open connections

One worker, TLS listener enabled. After a 32-connection warmup and 3 s, `vanguard-loadgen --hold` opens N keep-alive connections, sends one request on each, reads the whole response and keeps them open; the sample is 1 s later (the server side counted N established sockets every time). KB `VmRSS`.

| Protocol | Build | 0 | 32 | 64 | 128 | Per connection |
|---|---|---|---|---|---|---|
| HTTP/1.1 | `new` | 9,880 | 10,796 | 11,728 | 13,680 | 29.7 KB (29.6–30.0) |
| HTTP/1.1 | `aaa0411` | 9,236 | 10,188 | 11,152 | 13,088 | 30.1 KB (29.8–30.2) |
| h2c | `new` | 10,132 | 10,856 | 11,636 | 13,720 | 28.1 KB (28.1–28.2) |
| h2c | `aaa0411` | 9,664 | 10,404 | 11,232 | 13,292 | 28.6 KB (28.1–28.9) |
| HTTPS (HTTP/1.1) | `new` | 10,060 | 11,184 | 12,324 | 14,720 | 36.5 KB (36.2–36.6) |
| HTTPS (HTTP/1.1) | `aaa0411` | 9,408 | 10,480 | 11,636 | 14,004 | 35.8 KB (35.8–36.1) |

- An idle client connection costs about 30 KB (HTTPS about 36 KB), all anonymous memory, unchanged in this branch. Where it goes (Hyper's and h2's per-connection buffers, the connection task, rustls state) was not broken down.
- The task asked for 1,000 and 10,000 idle connections. The gateway serves at most 128 client connections per listener and instance (`http::MAX_CONNECTIONS`, divided among the workers); further connections wait in the kernel's accept queue without gateway memory. Opening 200 at once, exactly 128 were answered within 2 s on both builds. At the bound, idle connections cost about 3.8 MB (HTTP/1.1) and 4.7 MB (HTTPS) per listener.

### Burst, peak and drain

The 2026-12-15 burst (HTTP/1.1 with 32 connections, then h2c with 4 × 8 streams, then 128 connections to the 200 ms upstream; 5 s each), no admin, no TLS. KB `VmRSS`; peak is `VmHWM`.

| Workers | Build | Ready | Peak | 1 s after drain | 3 s | 8 s |
|---|---|---|---|---|---|---|
| 1 | `new` | 9,024 | 19,288 (19,276–19,664) | 15,128 (14,196–17,692) | 11,372 | 11,380 (11,196–11,428) |
| 1 | `aaa0411` | 8,300 | 18,424 (18,420–18,476) | 16,112 (12,448–16,992) | 10,404 | 10,404 (10,164–10,520) |
| 4 | `new` | 9,624 | 19,664 (19,364–19,884) | 17,032 (14,288–18,196) | 12,876 | 12,876 (12,352–13,192) |
| 4 | `aaa0411` | 8,916 | 18,840 (18,628–19,108) | 18,336 (16,040–19,260) | 12,220 | 12,220 (11,944–12,760) |

Every burst request succeeded (no errors). Peak stays far below 50 MB. The **one-second target (8 MB) is missed by both revisions**, and so is the 8 MB ready target: the 2026-12-15 acceptance was measured with glibc, before Hero's jemalloc became the allocator. With `_RJEM_MALLOC_CONF=dirty_decay_ms:250` (three rounds, `new`, one worker) the 1 s sample falls to 11.3 MB (11.0–11.3), the same as 8 s; with `dirty_decay_ms:0` to 10.9 MB, at a throughput cost in two of three rounds. Ready idle is 9.0 MB, of which 7.6 MB is the binary. Recorded in `research/hard-problems/memory-targets-since-jemalloc.md`.

## CPU per path (2.2)

One worker, TLS listener enabled, every request answered as expected (all `200`, the `404` path all `404`, zero errors). `c1` is one connection (latency), `c32` 32 connections (saturation of the one worker; h2c uses 4 connections × 8 streams). CPU is gateway microseconds per request; the middleware provider's CPU is not included.

| Path | Build | c1 CPU µs | c1 p50 / p99 µs | c1 rps | Saturated CPU µs | Saturated rps | Saturated p50 / p99 µs |
|---|---|---|---|---|---|---|---|
| HTTP/1.1 forward `/plain` | `aaa0411` | 27.0 (26.3–31.4) | 68 / 108 | 14,267 | 9.87 (9.31–10.52) | 101,316 (94,850–107,430) | 307 / 483 |
| | `new` | 35.7 (35.6–35.7) | 77 / 92 | 12,698 | 18.45 (18.43–18.77) | 54,218 (53,277–54,267) | 579 / 886 |
| | `new-s` (ring `s`) | 37.5 (37.1–39.3) | 80 / 103 | 12,378 | 20.75 (20.38–21.26) | 48,200 (47,035–49,069) | 652 / 1,008 |
| h2c gRPC forward `/grpc` | `aaa0411` | 35.8 (35.7–38.6) | 85 / 102 | 11,574 | 11.61 (11.55–13.39) | 85,992 (74,404–86,426) | 367 / 546 |
| | `new` | 48.1 (46.6–49.3) | 99 / 123 | 9,950 | 20.04 (20.01–20.29) | 49,800 (49,157–49,879) | 636 / 920 |
| HTTPS listener, HTTP/1.1 keep-alive | `aaa0411` | 28.1 (27.2–28.4) | 70 / 84 | 14,106 | 10.12 (10.06–10.64) | 98,872 (93,998–99,421) | 313 / 490 |
| | `new` | 37.4 (36.3–39.9) | 79 / 101 | 12,327 | 18.98 (18.88–19.55) | 52,693 (51,137–52,975) | 594 / 905 |
| Local `404` | `aaa0411` | 12.6 (12.3–13.1) | 33 / 43 | 29,590 | 4.01 (3.99–4.39) | 249,542 (227,794–250,624) | 125 / 179 |
| | `new` | 12.8 (12.6–12.9) | 33 / 41 | 29,648 | 4.20 (4.14–4.32) | 238,029 (231,570–241,881) | 131 / 181 |
| All seven plugins `/all` | `aaa0411` | 29.2 (26.8–30.5) | 71 / 85 | 13,791 | 11.12 (10.97–11.55) | 89,978 (86,578–91,132) | 346 / 527 |
| | `new` | 37.4 (37.2–38.7) | 80 / 96 | 12,393 | 20.00 (19.88–20.43) | 50,013 (48,955–50,321) | 628 / 953 |
| Replica base path `/based` (reserved-path guard on `new`) | `aaa0411`† | 27.2 (26.8–27.7) | 68 / 82 | 14,453 | 9.35 (9.27–9.43) | 106,985 (106,067–107,903) | 290 / 452 |
| | `new` | 35.6 (35.0–35.8) | 77 / 96 | 12,764 | 18.33 (18.29–18.51) | 54,558 (54,032–54,687) | 574 / 880 |
| Middleware chain of 1 | `new` | 58.8 (58.7–63.0) | 150 / 180 | 6,544 | 35.26 (34.83–38.31) | 28,365 (26,109–28,718) | 1,111 / 1,382 |
| Middleware chain of 2 | `new` | 85.7 (84.9–87.8) | 235 / 281 | 4,219 | 52.52 (52.38–52.71) | 19,046 (18,977–19,094) | 1,665 / 2,044 |
| Middleware chain of 4 | `new` | 137.1 (136.0–137.8) | 392 / 453 | 2,541 | 84.42 (84.35–88.33) | 11,849 (11,327–11,859) | 2,694 / 3,105 |
| | `new-s` (ring `s`) | 153.6 (152.4–158.9) | 405 / 556 | 2,453 | 99.51 (99.23–115.61) | 10,053 (8,650–10,082) | 3,172 / 3,682 |
| `X-Forwarded-For`, 1 element | `aaa0411`† (header unread) | 26.7 (26.3–27.2) | 68 / 82 | 14,596 | 9.56 (9.51–9.62) | 104,568 (103,964–105,173) | 295 / 462 |
| | `new`, peer trusted‡ | 36.4 (36.3–36.4) | 78 / 98 | 12,529 | 18.99 (18.68–19.30) | 52,682 (51,816–53,547) | 592 / 925 |
| `X-Forwarded-For`, 16 elements | `aaa0411`† (header unread) | 26.9 (26.3–27.6) | 68 / 82 | 14,576 | 9.59 (9.58–9.60) | 104,282 (104,157–104,407) | 296 / 460 |
| | `new`, peer trusted | 36.4 (36.2–37.6) | 79 / 101 | 12,528 | 19.24 (18.84–19.68) | 51,965 (50,800–53,088) | 599 / 943 |

† Two rounds (the third overlapped the excluded window). ‡ Two rounds at `c1`.

- **Every forwarded request costs about 8.5 µs more CPU than at `aaa0411`** (plain +8.6, h2c +8.4, HTTPS +8.9, plugins +8.9, base path +9.0), and a local `404`, which is not signed, costs the same (4.01 against 4.20 µs, overlapping rounds). The increase follows the ed25519 signature added by `gateway-signing`: one worker now saturates at 50–55k forwarded requests per second instead of 86–107k, and the 1-connection p50 rises by 9–14 µs. On macOS the same change measured a fifth of saturated throughput; on Linux, where the rest of the request is cheaper, the signature is almost half of the work. The connection hello removed it (`2026-12-17-connection-hello.md`: 11.5 µs per plain forward).
- **ring at `opt-level` 3 pays for itself**: 2.3 µs less per forwarded request than `s` (18.45 against 20.75), 15 µs less per request with four middleware.
- **Each named middleware costs about 16.5 µs of gateway CPU** (35.3, 52.5, 84.4 µs for chains of 1, 2, 4): the signed callback request, its response and the exchange.
- **The trusted `X-Forwarded-For` walk** costs 0.5–0.8 µs over the plain forward at saturation with 1 and 16 elements, overlapping the plain forward's rounds; that is within spread here (the dedicated record bounds it at 0.03–0.32 µs).
- **All seven plugins** add 1.2 µs over plain on `aaa0411` and 1.5 µs on `new`, within spread of each other.
- **The reserved-path guard** on a replica with a base path shows no cost: `/based` costs the same as `/plain` on both builds.

## Scaling (2.3)

Plain HTTP/1.1 forward (64 connections) and h2c gRPC forward (16 connections × 8 streams) at 1, 2, 4 and 8 workers, three rounds each, builds alternating. The second run (20:20–20:25 UTC, host load 4.3–10.8) is shown because it also recorded CPU per worker thread; a first run (19:49–19:54 UTC, load 6.7–16.5) agreed on every trend (its CPU per request: `aaa0411` HTTP/1.1 11.9, 12.2, 15.0, 22.3 µs; `new` 21.1, 21.4, 25.3, 39.4 µs).

| Protocol | Workers | `aaa0411` rps | `aaa0411` CPU µs | `new` rps | `new` CPU µs | Cores used by gateway, load generator and upstream (`aaa0411` / `new`) |
|---|---|---|---|---|---|---|
| HTTP/1.1 | 1 | 80,208 (74,033–80,713) | 12.44 (12.36–13.46) | 45,754 (42,434–45,983) | 21.82 (21.74–23.49) | 2.3 / 1.8 |
| | 2 | 138,470 (122,483–139,068) | 14.40 (14.32–16.28) | 82,226 (71,041–83,302) | 24.28 (23.96–28.06) | 4.4 / 3.4 |
| | 4 | 196,269 (183,084–200,642) | 19.40 (18.34–20.14) | 125,058 (114,982–132,057) | 31.88 (30.06–34.53) | 7.4 / 6.8 |
| | 8 | 170,279 (161,629–177,092) | 26.68 (24.59–26.88) | 143,336 (125,413–150,053) | 43.20 (40.44–43.51) | 7.5 / 8.7 |
| h2c | 1 | 69,927 (69,429–74,996) | 14.29 (13.32–14.39) | 42,119 (42,118–45,414) | 23.74 (22.01–23.74) | 3.3 / 2.4 |
| | 2 | 114,188 (101,533–121,572) | 17.13 (16.16–19.03) | 73,706 (65,025–74,220) | 27.02 (26.71–30.56) | 6.0 / 4.5 |
| | 4 | 136,134 (130,657–144,262) | 20.54 (19.79–20.63) | 105,440 (87,160–108,061) | 33.73 (33.18–35.68) | 7.4 / 7.4 |
| | 8 | 151,868 (140,858–162,071) | 23.92 (22.20–25.84) | 108,421 (100,663–112,701) | 36.62 (36.35–41.97) | 8.6 / 8.0 |

- **One to two workers scales almost linearly** (HTTP/1.1 1.7–1.8×), with CPU per request up 2–16% between runs. From four workers the gateway, the load generator (1.5–2.7 cores) and the upstream (1.3–2.1 cores) together use 7–9 of the 12 cores, on a host that also runs another virtual machine and has 4 efficiency cores: **at 4 and 8 workers the host is the limit, not the gateway**, and the saturated throughput in those rows is not a property of the gateway. CPU per request rises with it, as it would when threads share cores, land on efficiency cores, and each worker handles fewer requests per wakeup.
- **The shared `Arc<Snapshot>` reference count is not the cause.** Every forwarded request clones and drops the snapshot `Arc` that all workers share (route selection) and the address book `Arc` (balancing): two atomic increments and decrements on cache lines every worker writes. A scratch build kept a worker-local `Rc` around the snapshot `Arc` for requests and borrowed the address book instead (no shared atomic per request for either), and ran the same scaling workload against `new`, alternating, three rounds (host load 5.4–22.5, median 10.2): CPU per request on HTTP/1.1 at 1, 2, 4, 8 workers was 24.5, 26.8, 37.9, 44.7 µs for the experiment and 21.9, 27.9, 34.2, 43.3 µs for `new`; on h2c 27.0, 32.9, 38.1, 39.3 against 27.6, 29.5, 37.5, 37.4. Every pair overlaps its rounds' ranges and neither build is ahead consistently. The code was not changed.
- **macOS `sample`** (the native `new` build, HTTP/1.1, 64 connections, 4 s) shows the same user-time frames at 1 and 8 workers: `ring`'s ed25519 field arithmetic on top (`fe_mul_impl`, `fe_loose_invert`, `table_select`), then socket calls; no reference-count or `drop_in_place` frame of the snapshot or address book is among them. At 8 workers jemalloc's single shared arena appears (`__psynch_mutexwait` 11, `__ulock_wait2` 13 and `je_arena_dalloc_small` 11 samples against about 1,000 samples of signing frames), which is small at this load.
- **Connections do not spread evenly across workers.** Every worker accepts from the same listening socket, and the first worker to wake accepts whatever is queued. With 16 h2c connections and 8 workers, 2 to 6 workers served nothing in every run; with 4 workers, 1 or 2 did in several runs; with 64 HTTP/1.1 connections and 8 workers the least busy worker used 0–60% of a core while the busiest used 84–96%. A gateway with few long-lived connections (an edge balancer's h2 connections, for example) can leave most of its workers idle. Recorded in `research/hard-problems/connection-spread-across-workers.md`.

## Conclusions

- **Memory per worker is small next to the rest of an instance**: about 0.2 MB at rest and 0.43 MB once a worker has served traffic, unchanged in this branch. The per-worker allowance for the spec is 0.5 MB. A gateway's ready memory is mostly the binary (7.6 MB of 9.0 MB), which instances on one kernel share; each further instance there costs about 2.1 MB.
- **Routes cost about 1.3 KB each** and are shared by all workers; connections about 30 KB each (36 KB with TLS), at most 128 per listener per instance.
- **The 8 MB idle and post-burst targets are not met**, at the branch start or now; jemalloc's one-second decay explains most of the one-second miss and the binary most of the idle miss (`research/hard-problems/memory-targets-since-jemalloc.md`).
- **CPU per forwarded request nearly doubled in this release** (9.9 to 18.5 µs on HTTP/1.1, one worker), all of it the ed25519 signature; a local `404` is unchanged. One middleware hop adds about 16.5 µs. Superseded: the connection hello signs once per new upstream connection instead (`2026-12-17-connection-hello.md`).
- **More workers give more throughput** while the host has free cores (1.8× at two workers here); the shared snapshot reference count does not limit it. Uneven connection spread does, when connections are few.
- Rerun `2026-12-17-cost-budget.sh` on a quiet Linux host with the load generator on another machine before quoting saturated throughput at four or more workers.
