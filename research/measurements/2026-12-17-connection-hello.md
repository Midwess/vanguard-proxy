# Connection Hello against Per-Request Signing (2026-12-17)

What replacing the per-request `Vanguard-Signature` with a connection hello (one signed PROXY protocol v2 preamble per new upstream connection, plain `vanguard-*` headers per request) costs and saves: gateway CPU per request on the paths that signed, how often new upstream connections (and so hellos) happen under steady and bursty load, the CPU of one new connection, and memory.

**Read the caveats first.**

- **Shared host.** Linux in a local container on a developer Mac that also ran an x86_64 virtual machine and an IDE, as in `2026-12-17-cost-budget.md`. Host 1-minute load average (includes the container): run A median 4.7 (2.3–12.1; the 12.1 is the first sample, while a cross build finished), run B median 5.1 (3.0–8.9); logged every 5 s (`hostload.log`). Inside the container the load average was 2.0 (0.0–3.0) and 1.9 (0.0–2.5). During run B the author edited files (no builds). Builds alternate within every round and rotate their order; the spread is reported.
- **Load generator and upstream on the same host.** One gateway worker is the bottleneck at saturation (as in the cost budget); CPU microseconds per request (gateway process CPU time over answered requests) is the robust metric. Saturated throughput is not a property of the gateway alone.
- **Not the deployment image.** Workspace `release` profile (fat LTO, one codegen unit, `opt-level = "s"`, ring at `opt-level` 3); the published image builds at `opt-level` 3.
- **The upstream skips the hello unverified.** `vanguard-loadgen serve` reads past a PROXY v2 header without checking it, so upstream CPU is not comparable between builds and is not reported. The middleware provider is each build's own SDK `approve` example, which verifies (per request at `head`, per connection at `hello`, nothing at `presign`); its CPU is not included either.

## Setup

| Item | Value |
|---|---|
| Builds | `presign` = `46a5c10` (the commit before gateway signing); `head` = `1dfbe19` (branch head with per-request signing, the baseline); `hello` = `12f3880` (proxy and SDK with the connection hello) plus this record's `vanguard-loadgen` changes. Each built in its own worktree with its own `approve` example. The SDK listener commit `0b4884e` came after the runs and does not change the proxy |
| Toolchain | rustc 1.100.0, `--target aarch64-unknown-linux-gnu`, cross-compiled on macOS with zig 0.15.2 (glibc 2.36) as in `2026-12-17-cost-budget.sh` |
| Machine | Apple M4 Pro (12 cores: 8 performance, 4 efficiency), 48 GB, macOS 27.2 |
| Runtime | `rust:1.100-bookworm` in Apple `container` 1.6.0, Linux 6.18.35, 12 vCPUs, 4 GB; PostgreSQL 18.1 on the host through a TCP relay, one database per build |
| Gateway | Proxy only (`VANGUARD_ADMIN_ENABLED=false`, a separate admin-enabled process takes registrations), one worker unless stated, `RUST_LOG=warn`, TLS listener on in `paths` |
| Configuration | Service `bench` with `/plain` and `/mw1` (chain of one named middleware), `bench-grpc` (`/grpc`, `grpc://` replica), `bench-slow` (`/slow`, upstream holding each response 200 ms), `bench-close` (`/close`, upstream answering `Connection: close`). Pool defaults: 64 idle connections per origin, 256 per worker, 500 ms idle timeout except each origin's newest (30 s), trimmed every 250 ms |
| Load | `vanguard-loadgen` (`opt-level` 3) with `authorization` and `origin` headers; 1 s warmup, then 5 s measured |
| Scripts | `2026-12-17-connection-hello.py` (reuses `2026-12-17-cost-budget.py`'s `Run`; `summarize` prints the tables below) and `2026-12-17-connection-hello.sh` next to this file. Run A: `head,hello`, phases `paths close connrate memory`, 05:52–06:12 UTC. Run B: `presign,hello`, phases `paths close`, 06:15–06:25 UTC |

Three rounds per phase; values are `median (min–max)`.

## CPU per request (run A: per-request signing against the hello)

One worker. `c1` is one connection, `c32` 32 connections (h2c: 4 connections × 8 streams). Every request answered as expected, zero errors.

| Path | Shape | `head` CPU µs | `hello` CPU µs | `head` rps | `hello` rps | `head` p50 / p99 µs | `hello` p50 / p99 µs |
|---|---|---|---|---|---|---|---|
| HTTP/1.1 `/plain` | c1 | 35.70 (34.33–36.12) | 27.74 (27.21–28.24) | 12,628 | 14,187 | 77 / 114 | 69 / 94 |
| | c32 | 18.82 (18.70–18.93) | **11.21** (11.13–11.47) | 53,118 | 89,189 | 590 / 901 | 351 / 527 |
| h2c gRPC `/grpc` | c1 | 46.67 (46.33–46.81) | 38.19 (37.80–38.85) | 10,166 | 11,065 | 97 / 131 | 88 / 123 |
| | c4x8 | 20.29 (20.28–20.53) | **13.17** (13.08–13.20) | 49,079 | 75,560 | 644 / 935 | 416 / 619 |
| HTTPS listener `/plain` | c1 | 36.33 (35.60–36.73) | 28.06 (27.59–29.12) | 12,494 | 14,090 | 78 / 108 | 69 / 105 |
| | c32 | 19.12 (19.11–19.24) | **11.64** (11.63–11.68) | 52,307 | 85,781 | 600 / 908 | 363 / 559 |
| Local `404` | c1 | 12.90 (12.84–13.16) | 12.54 (12.43–13.20) | 29,256 | 29,473 | 33 / 46 | 33 / 44 |
| | c32 | 4.58 (4.50–4.59) | 4.33 (4.32–4.35) | 218,012 | 230,853 | 143 / 213 | 135 / 195 |
| One middleware `/mw1` | c1 | 61.15 (60.33–61.57) | 44.63 (44.52–45.68) | 6,378 | 8,886 | 151 / 224 | 108 / 163 |
| | c32 | 37.04 (36.89–37.06) | **17.29** (17.28–17.61) | 27,001 | 57,738 | 1,171 / 1,412 | 544 / 773 |

- **Every forward is 7.1–7.6 µs cheaper** at saturation (plain −7.6, h2c −7.1, HTTPS −7.5), the per-request ed25519 signature the hello removes; one worker forwards 64–68% more requests. The local `404`, which never signed, is unchanged within spread.
- **One middleware costs 19.8 µs less per request** (37.04 → 17.29): the callback's signature and the forward's are both gone, and the chain's p50 at one connection falls from 151 to 108 µs. The provider no longer verifies per request either (not measured here; it was 17–20 µs per callback in `2026-12-17-gateway-signing.md`).
- **Single-connection latency** falls by 8 µs at p50 (77 → 69 µs plain) and 43 µs with one middleware.

## Against the build before signing (run B)

| Path | Shape | `presign` CPU µs | `hello` CPU µs | Difference |
|---|---|---|---|---|
| HTTP/1.1 `/plain` | c32 | 11.05 (10.85–11.34) | 11.46 (11.36–11.66) | +0.4 |
| | c1 | 29.07 (27.36–29.81) | 29.83 (29.40–33.12) | +0.8 |
| h2c gRPC `/grpc` | c4x8 | 12.20 (12.17–12.23) | 12.99 (12.92–13.22) | +0.8 |
| HTTPS listener | c32 | 11.31 (11.21–11.57) | 11.88 (11.68–11.92) | +0.6 |
| Local `404` | c32 | 4.47 (4.39–4.70) | 4.59 (4.51–4.62) | within spread |
| One middleware `/mw1` | c32 | 16.96 (16.70–19.87) | 17.74 (17.18–17.91) | +0.8 (overlapping) |

**The per-request cost is back to within 0.4–0.8 µs of the build before signing** (the `404` and the middleware rows overlap). The remainder is consistent across forwarding paths and fits what the hello build still does per request: format and allocate three header values (`vanguard-client-ip`, `vanguard-request-id`, `vanguard-route`), scan the request's header names for `vanguard-*` at ingress, and compare the pooled connection's service and replica. `hello`'s own plain c32 median moved by 0.25 µs between runs A and B (11.21 against 11.46).

## CPU per new upstream connection

The `/close` upstream answers every request with `Connection: close`, so every request opens a new upstream connection: a worst case for the hello.

| Shape | `presign` | `head` | `hello` |
|---|---|---|---|
| c1 CPU µs | 47.15 (46.73–48.39) | 55.25 (55.10–57.26) | 57.13 (56.13–57.54) run A; 59.90 (58.87–62.01) run B |
| c32 CPU µs | 26.02 (25.82–26.55) | 35.17 (35.02–35.24) | 39.63 (39.56–39.72) run A; 40.03 (39.48–40.45) run B |
| c32 rps | 38,218 | 28,373 | 25,191 / 24,917 |

- **A new upstream connection costs about 13–14 µs more gateway CPU with the hello than with nothing** (c32 40.0 against 26.0; c1 59.9 against 47.2, run B). That is the signature (7.5–8.5 µs, see the per-request rows) plus `getsockname`, a separate `write` for the preamble before the request, and the connection identity's three allocations.
- Against per-request signing in the same worst case, the hello costs 1.9–4.5 µs more per request (both sign once per request here; the hello adds the syscalls).
- Every accepted connection counted by the upstream on `hello` carried a hello (`accepted` = `hellos` in every run).

## New connections under load (run A, `connrate`)

New upstream connections counted by the upstream during each case. Both builds open the same number: the pool's behavior is unchanged; on `hello` each one is a hello.

| Case | Requests | New connections | Per second | Per 1,000 requests (`hello`) |
|---|---|---|---|---|
| Steady HTTP/1.1, 32 client connections, 5 s | 433,729 (`hello`), 265,286 (`head`) | 31 | 6.2 | 0.07 |
| Steady h2c, 4 × 8 streams, 5 s | 376,104 | 0 | 0 | 0 |
| Steady, 128 connections to the 200 ms upstream, 5 s | 2,949 | 1,599 (1,599–1,663) | 320 | 542 |
| Bursts: 5 × (0.5 s at 64 connections, 1.5 s idle) | 187,753 | 302 (298–312) | 30 | 1.6 |
| Bursts: 5 × (0.5 s at 64 connections, 0.3 s idle) | 190,709 | 106 (99–117) | 26 | 0.56 |

- **Steady keep-alive traffic opens almost no connections.** The 31 in the steady HTTP/1.1 case are one refill after the 1.1 s pause between the warmup and the measured run, longer than the 500 ms idle timeout; h2c reuses its one connection.
- **Each idle gap longer than 500 ms costs one refill**: about 60 new connections per burst of 64 concurrent requests after a 1.5 s gap, about 21 after a 0.3 s gap.
- **More concurrent requests than the 64 idle connections an origin keeps churn connections continuously**: with 128 requests in flight to the slow upstream, every other request opened a new connection (320 per second). This is pre-existing pool behavior, not new; with the hello each costs about 14 µs, 4.5 ms of CPU per second here. Raising `max_idle_per_origin` would remove it, at the memory cost of more idle connections.

## Memory (run A)

The 2026-12-15 burst (HTTP/1.1 32 connections, then h2c 4 × 8, then 128 connections to the 200 ms upstream; 5 s each), no TLS. KB `VmRSS`; peak is `VmHWM`. Every request succeeded.

| Workers | Build | Ready | Peak | 1 s after drain | 8 s after drain |
|---|---|---|---|---|---|
| 1 | `head` | 8,772 (8,764–8,776) | 19,208 (19,172–19,296) | 13,248 (12,668–13,420) | 10,956 (10,644–11,036) |
| 1 | `hello` | 8,580 (8,568–8,588) | 19,396 (19,360–19,476) | 12,476 (12,204–12,784) | 11,200 (10,928–11,316) |
| 4 | `head` | 9,356 (9,352–9,364) | 19,268 (19,112–19,844) | 15,856 (15,656–19,512) | 12,440 (12,416–12,776) |
| 4 | `hello` | 9,172 (9,160–9,180) | 19,684 (19,328–19,796) | 16,608 (14,568–17,004) | 12,532 (12,360–12,648) |

- Ready memory is about 190 KB lower at one and four workers (not attributed; the per-request signer and its scratch buffer are gone); peak and post-drain memory overlap between the builds. The hello build pushed 64% more HTTP/1.1 requests through the same burst at one worker (85,854 against 52,430 rps).
- After the `paths` runs (one worker, TLS on): `VmRSS` 12,544 KB `head` against 12,664 KB `hello` (run A), 12,568 KB `presign` against 12,296 KB `hello` (run B): within spread.
- Each pooled connection now holds a reference to its target (service and replica, one allocation per connection, shared with the request using it); idle client connections were not remeasured (`2026-12-17-cost-budget.md`: about 30 KB each).

## Conclusions

- The hello restores the gateway's per-request CPU to within 0.4–0.8 µs of the build before signing (11.5 against 11.1 µs per plain forward at saturation) and makes one middleware hop cost about what it did then (17.7 against 17.0 µs per request with one middleware).
- Its cost moved to new upstream connections: about 14 µs of gateway CPU each. Steady keep-alive traffic opens almost none; bursts after more than 500 ms idle refill the pool; an origin with more than 64 requests in flight churns connections continuously, as it did before.
- Possible follow-ups, done since in `2026-12-17-connection-capacity.md`: write the preamble together with the first request (one `write` instead of two), and revisit `max_idle_per_origin` for high-concurrency origins. The hello now shares the first write (about 4 µs less per new connection at 32 connections), and an origin may keep up to 256 idle connections (no churn up to 256 requests in flight). Rerun on a quiet host with the load generator elsewhere before quoting saturated throughput.
