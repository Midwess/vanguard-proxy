# Connection Capacity (2026-12-17)

What one open client connection costs, where that memory goes, what changed it, and how many connections an instance serves. The user's goal: at least 1,000 client connections per instance, and less memory per connection so more proxy instances fit on a machine.

**Read the caveats first.**

- **Shared host.** Linux in a local container on a developer Mac that also ran an x86_64 virtual machine, an IDE and other agents' builds, as in `2026-12-17-cost-budget.md`. Builds rotate their order in every round and the spread is reported. Host load average is logged every 5 s next to the results (`hostload.log`). One `https` CPU sample of `limit` (37.9 µs) overlapped a container started by hand and is an outlier.
- **Load generator on the same host.** `vanguard-loadgen` and the upstreams ran in the same container. CPU microseconds per request (gateway process CPU time over answered requests) is the robust CPU metric; saturated throughput is not a property of the gateway alone.
- **Not the deployment image.** Workspace `release` profile (fat LTO, one codegen unit, `opt-level = "s"`, ring at `opt-level` 3). The published image builds at `opt-level` 3.
- **Idle means after one request.** Every held connection sent one request and read the whole response first, as clients do; a connection that never sent a request costs less (no request state was ever touched).

## Setup

| Item | Value |
|---|---|
| Builds | `pre` = `cab9f6b` (before this work: 128 connections per listener); `limit` = `bd32546` (`VANGUARD_MAX_CONNECTIONS`, the shared per-worker budget); `box` = `12041bb` (`limit` + the request pipeline's future boxed per request); `detach` = `b3906ab` (`box` + header values detached for HTTP/2 clients); `hello` = `detach` + the hello coalesced with the first write; `idle` = `detach` + `max_idle_per_origin` 256. Each built from its own worktree with every source file touched first (a shared target directory once served `limit`'s binary as `box`; that run is excluded) |
| Toolchain | rustc 1.100.0, `--target aarch64-unknown-linux-gnu`, cross-compiled on macOS with zig 0.15.2 (glibc 2.36) as `2026-12-17-cost-budget.sh` describes |
| Machine | Apple M4 Pro (12 cores: 8 performance, 4 efficiency), 48 GB, macOS 27.2.1 |
| Runtime | `rust:1.100-bookworm` in Apple `container` 1.6.0, Linux 6.18.35 (4 KiB pages), 12 vCPUs, 4 GB; PostgreSQL 18.1 on the host through a TCP relay |
| Gateway | Proxy only (`VANGUARD_ADMIN_ENABLED=false`), one worker, `RUST_LOG=warn`, TLS listener on, `VANGUARD_MAX_CONNECTIONS=8448` for every build but `pre` |
| Configuration | `/plain` and `/grpc` on one upstream (`serve --body-bytes 256`), `/slow` (each response held 200 ms), `/close` (every response `Connection: close`) |
| Memory | `/proc/<pid>/status` (`VmRSS`, `VmHWM`) and `smaps_rollup` (`Pss_Anon`); KB is 1,024 bytes |
| Attribution | dhat through Hero's `allocator-heap-profiling` feature on macOS (release, `debug = "line-tables-only"`), live bytes per allocation site at the heap peak with 128 idle connections, over a profile without connections; and a scratch build logging `hero::allocator::stats` every 250 ms on Linux |
| Scripts | `2026-12-17-connection-capacity.py` (phases `migrate register conns cpu burst churn`; `summarize` prints the tables), `2026-12-17-connection-capacity.sh` (the container), `2026-12-17-connection-capacity-dhat.py` (attribution) |

Three rounds per phase; values are `median (min–max)`.

## Where an idle connection's memory went (attribution)

Live heap bytes per idle connection by allocation site (dhat, 128 connections, one request each). `before` is `cab9f6b`; `after` is this change's head.

| Site | HTTP/1.1 before | after | h2c before | after | HTTPS before | after |
|---|---|---|---|---|---|---|
| Hyper's in-flight service future slot (`http1::Server`, allocated at the first request, kept until close) | 18,582 | — | — | — | 18,582 | — |
| Hyper HTTP/1.1 write buffer (`WriteBuf`, 8 KiB, allocated at accept) | 8,128 | 8,128 | — | — | 8,128 | 8,128 |
| Hyper HTTP/1.1 read buffer (reserved again while waiting for the next request) | 8,128 | 8,128 | — | — | 8,128 | 8,128 |
| The connection's task (`spawn_local`: Hyper's auto connection, the TLS stream, Vanguard's per-connection state) | 4,953 | 4,953 | 4,957 | 4,957 | 4,953 | 4,953 |
| h2 write buffer (`FramedWrite`, 16 KiB) | — | — | 16,384 | 16,384 | — | — |
| h2 read buffer (`FramedRead`, 8 KiB) | — | — | 8,192 | 8,192 | — | — |
| h2 HPACK and frame state (4 KiB buffer, stream slab, tables) | — | — | 8,605 | 8,605 | — | — |
| An upstream connection's 8 KiB read buffer, pinned by response header values the client's HPACK encoder indexed | — | — | 8,192 | — | — | — |
| rustls (deframer buffer about 4 KiB, record keys 2 × 560, handshake state) | — | — | — | — | 6,400 | 6,400 |
| Request header cache, write queue, I/O registration, timers, small state | 1,802 | 1,743 | 751 | 768 | 1,894 | 1,835 |
| **Total live bytes** | **41,593** | **22,952** | **47,081** | **38,906** | **48,085** | **29,444** |

Hyper's and h2's buffers have no setting that changes these sizes (`max_buf_size` only caps growth and must be at least 8 KiB; h2's codec buffers are constants). On Linux, jemalloc's live bytes per connection agree with dhat's (`after`, 4,096 connections: 23,264 bytes HTTP/1.1, 39,686 h2c, 29,756 HTTPS), and RSS is about half of that: an 8 KiB buffer that received a 300-byte request has one 4 KiB page resident.

Two of the costs were Vanguard's own and are gone:

- **The pipeline's future in every idle HTTP/1.1 connection.** Hyper's HTTP/1.1 server allocates a slot for one service future per connection at its first request and keeps it until the connection closes. Vanguard's service future holds the whole request pipeline's state (18.6 KB). The service now boxes that future per request, so an idle connection keeps an 8-byte pointer and the state is allocated only while a request runs (`12041bb`).
- **Upstream read buffers pinned by HTTP/2 clients.** An upstream's response header values are slices of the upstream connection's read buffer, and an HTTP/2 client connection's HPACK encoder keeps the values it indexes for the connection's life, so each idle h2 client connection held an 8 KiB upstream buffer (and the upstream connection had to allocate a new one for its next response). For HTTP/2 clients the header values now move into one small allocation before the response goes out (`b3906ab`). Copying small data frames as well (h2 keeps a connection's last data frame until it writes again) made no difference and was dropped.

A third was a regression of this change caught by the profile: wrapping each connection's future in an `async` block to hold its budget slot stored the future twice (task 9,779 bytes); a pinned struct holds the slot instead (`bd32546`).

## Idle connections (RSS)

One worker. After a 32-connection warmup and 3 s, `vanguard-loadgen --hold` opens N keep-alive connections, one request each, and keeps them; the sample is 1 s after the last one answered (the server counted N established sockets every time). `drained` is 3 s after all 4,096 closed. KB `VmRSS`.

| Protocol | Build | 0 | 128 | 1,024 | 4,096 | Drained | KB per connection at 128 / 1,024 / 4,096 |
|---|---|---|---|---|---|---|---|
| HTTP/1.1 | `pre` | 9,332 | 13,752 | — | — | 9,548 | 34.5 / — / — |
| | `limit` | 9,292 | 13,712 | 45,248 | 153,828 | 16,348 | 34.5 / 35.1 / 35.3 |
| | `box` | 9,272 | 10,600 | 20,536 | 60,200 | 17,844 | 10.6 / 11.0 / **12.4** |
| | `detach` | 9,300 | 10,624 | 20,544 | 60,788 | 16,632 | 10.4 / 11.0 / 12.6 |
| h2c | `pre` | 9,768 | 13,080 | — | — | 10,252 | 25.8 / — / — |
| | `limit` | 9,752 | 13,036 | 39,864 | 130,716 | 23,176 | 25.6 / 29.4 / 29.5 |
| | `box` | 9,656 | 13,024 | 39,660 | 131,244 | 23,344 | 26.2 / 29.3 / 29.7 |
| | `detach` | 9,664 | 12,476 | 35,064 | 113,068 | 23,776 | 22.1 / 24.8 / **25.3** |
| HTTPS (HTTP/1.1) | `pre` | 9,540 | 14,788 | — | — | 10,052 | 41.0 / — / — |
| | `limit` | 9,472 | 14,712 | 52,052 | 180,468 | 20,552 | 41.0 / 41.6 / 41.8 |
| | `box` | 9,484 | 11,660 | 27,592 | 87,356 | 19,720 | 17.0 / 17.7 / **19.0** |
| | `detach` | 9,468 | 11,644 | 27,576 | 87,776 | 21,936 | 17.1 / 17.7 / 19.1 |

Ranges over the rounds are within 1% of every median above (the summary prints them).

- **Per idle connection, now:** 12.4 KB HTTP/1.1, 19.0 KB HTTPS, 25.3 KB h2c at 4,096 connections (a little less at 128 and 1,024), against 35.3, 41.8 and 29.5 KB before: **−65%, −55% and −14%**. Anonymous PSS grows by the same amounts.
- **At the default limit, 1,024 idle connections:** 20.5 MB RSS (HTTP/1.1), 27.6 MB (HTTPS), 35.1 MB (h2c), one worker, against 45.2, 52.1 and 39.9 MB at `limit`.
- **4,096 idle connections** fit in 60 MB (HTTP/1.1), 87 MB (HTTPS) and 113 MB (h2c).
- `limit` costs the same as `pre` at 128 connections: the new limit and shared budget add nothing per connection.
- **After 4,096 connections close**, RSS is 16–24 MB three seconds later. The scratch build shows jemalloc's live bytes back to about 1 MB at once and its resident bytes down from 101–166 MB to 12–13 MB within two seconds, where they stay: about 11 MB of allocator metadata and pages not yet purged after such a peak, not connection state (`research/hard-problems/memory-targets-since-jemalloc.md`).

## CPU per request

One worker, TLS on, 1 s warmup then 5 s measured; every request answered `200`, zero errors. `c32` is 32 connections, `4x8` 4 connections × 8 streams.

| Path | `limit` | `box` | `detach` | `hello` | `idle` |
|---|---|---|---|---|---|
| HTTP/1.1 `/plain` c32 | 11.47 (10.98–11.72) | 10.85 (10.79–12.02) | 11.16 (11.12–11.32) | 11.13 (10.81–11.26) | 11.24 (10.90–11.27) |
| h2c `/plain` 4x8 (HTTP/1.1 upstream) | 12.70 (12.66–12.75) | 12.77 (12.10–13.84) | 12.21 (12.14–12.40) | 12.17 (12.17–12.22) | 12.52 (12.29–12.58) |
| h2c gRPC `/grpc` 4x8 | 13.17 (13.03–13.21) | 12.56 (12.46–12.93) | 12.83 (12.77–12.98) | 12.46 (12.32–12.74) | 12.65 (12.58–13.26) |
| HTTPS `/plain` c32 | 11.70 (11.65–37.91) | 11.99 (11.41–12.02) | 11.78 (11.72–12.08) | 11.81 (11.48–12.18) | 12.08 (11.54–13.13) |
| HTTP/1.1 `/plain` c1 | 29.42 (28.59–33.08) | 28.24 (28.02–29.00) | 28.62 (27.91–29.48) | 28.25 (28.05–31.20) | 28.79 (27.42–29.30) |

CPU per request is unchanged within spread by every change: boxing the pipeline's future per request (one allocation and free of about 18.6 KB) and detaching HTTP/2 header values (one allocation and a copy of a few hundred bytes) do not show at this resolution. Saturated throughput is 87–92k requests per second for HTTP/1.1 at every build.

## Burst

The 2026-12-15 burst (HTTP/1.1 32 connections, h2c 4 × 8, 128 connections to the 200 ms upstream; 5 s each), no TLS. KB `VmRSS`; peak is `VmHWM`. Every request succeeded.

| Build | Ready | Peak | 1 s after drain | 8 s after drain |
|---|---|---|---|---|
| `limit` | 8,396 (8,384–8,400) | 20,200 (19,904–20,504) | 14,928 (13,328–18,484) | 10,828 (10,752–11,112) |
| `box` | 8,400 (8,380–8,408) | 20,996 (20,240–21,372) | 14,300 (14,044–14,952) | 10,848 (10,744–11,008) |
| `detach` | 8,384 (8,384–8,404) | 20,380 (20,360–20,660) | 14,552 (12,388–16,800) | 11,084 (11,016–11,116) |
| `hello` | 8,472 (8,456–8,476) | 20,736 (20,400–21,012) | 15,788 (13,360–17,652) | 11,124 (10,968–11,260) |
| `idle` | 8,408 (8,388–8,408) | 19,480 (19,228–19,956) | 15,364 (13,532–16,788) | 10,924 (10,612–11,176) |

Ready, peak and post-drain memory overlap between every build: the burst holds at most 128 connections, and its requests are in flight, so the boxed pipeline state is allocated either way.

## Upstream connection churn

Requests to one origin with more in flight than its pool kept idle (`/slow`, each response held 200 ms; 32, 128 and 256 client connections), and with a new upstream connection for every request (`/close`, the upstream answers `Connection: close`; 1 and 32 connections). New connections are the upstreams' accept counters over the 5 s run; for `/close` they lag by up to a second (the counter prints once a second), so read them as one per request. CPU is gateway µs per request; RSS is sampled after the run.

| Shape | Build | rps | New upstream connections per second | CPU µs per request | RSS KB |
|---|---|---|---|---|---|
| `/slow` 32 | `limit` | 154 | 0 | 96.77 (87.67–99.76) | 10,620 |
| | `idle` | 154 | 0 | 99.01 (98.87–100.59) | 10,816 |
| `/slow` 128 | `limit` | 602 (602–614) | 333 (320–333) | 156.04 (146.27–160.31) | 18,452 |
| | `box` | 606 | 335 (314–350) | 163.53 (159.71–167.09) | 17,080 |
| | `detach` | 602 | 346 (320–346) | 157.89 (151.59–157.92) | 17,888 |
| | `hello` | 606 | 350 (325–371) | 153.23 (146.13–156.10) | 19,220 |
| | `idle` | **614** | **0** | **84.01 (70.89–88.46)** | 18,048 |
| `/slow` 256 | `limit` | 1,190 | 922 (922–1,045) | 177.19 (163.15–177.55) | 14,036 |
| | `idle` | **1,218 (1,210–1,229)** | **5 (4.8–5.6)** | **84.44 (71.19–91.59)** | 17,292 |
| `/close` 1 | `limit` | 8,334 | (one per request) | 57.33 (56.78–57.92) | 10,868 |
| | `hello` | 8,274 | | 57.15 (56.62–57.62) | 10,464 |
| `/close` 32 | `limit` | 24,962 (24,794–24,966) | (one per request) | 40.01 (39.99–40.26) | 11,964 |
| | `box` | 25,031 | | 39.90 (39.58–40.10) | 12,044 |
| | `detach` | 24,995 | | 39.97 (39.61–40.59) | 11,784 |
| | `hello` | **27,939 (27,718–28,452)** | | **35.70 (35.09–35.86)** | 12,052 |
| | `idle` | 24,927 | | 40.07 (39.71–40.41) | 12,680 |

- **Churn above 64 requests in flight is gone with `max_idle_per_origin` 256** (`idle`): 333 new connections a second at 128 in flight and 922 at 256 become 0 and 5, each a TCP connect and a signed hello saved, and gateway CPU per request at that origin halves (156 → 84 µs, 177 → 84 µs; these per-request numbers include each worker wakeup at only 600–1,200 requests a second). Memory is unchanged: at 128 and 256 in flight the connections exist either way, open or reopened, and the idle trim closes them 500 ms after load falls. The pool's whole-worker allowance stays 256 idle connections, which the open-file limit already counts.
- **Coalescing the hello with the first write** (`hello`) saves 4.3 µs of gateway CPU per new connection at 32 concurrent connections (35.7 against 39.9–40.1 µs, no overlap) and raises that worst case's throughput by 12%. At one connection, where the run is latency-bound, it is within spread.

### Only idle connections against the pool total (re-run, macOS)

A code review found that the pool counted HTTP/1.1 connections with a request in flight against the worker's 256: a connection goes back to the pool when its request is sent, so one busy origin filled the total and every other origin's connections were closed on return. `43ae200` counts only idle (ready) connections at the total, checked only there, and the trim brings idle connections back under 256 once in-flight ones finish. The churn phase was re-run for the affected case, one origin with 128 and 256 requests in flight, plus `mixed`: 256 in flight to the slow origin while 8 connections send to a second, fast origin.

- **Not the setup above.** Containers were off limits for this re-run, so it ran natively on the macOS host (Apple M4 Pro, 12 cores, 48 GB, macOS 27.2.1) with the gateway, the load generator and both upstreams on loopback: rustc 1.100.0, workspace `release` profile, `aarch64-apple-darwin`, one worker, `VANGUARD_MAX_CONNECTIONS=1024`, PostgreSQL 18.1 on loopback. Builds: `base` = `02f7332` (in-flight connections count), `new` = `43ae200`, each from its own worktree and target directory. Script: `2026-12-17-pool-idle-total.py` (the `churn` phase ported to `ps` for CPU and RSS, with per-upstream connection counts). CPU comes from `ps -o time` (10 ms resolution, about 3 µs per request at these rates); compare the builds with each other, not with the Linux numbers above.
- **Round 2 of `mixed` is excluded from the reading below**: in `base` it exhausted the host's ephemeral ports (`local_ports_exhausted`, 7,543 errors, 3,262 new fast-origin connections), and `new`, run right after it, met the ports still in `TIME_WAIT` (1,775 client errors, none in the gateway's log). Both are in the table's ranges.

Three rounds, rotated order; `median (min–max)`; connections per second over the 5 s run.

| Shape | Build | rps | New slow-origin connections per second | New fast-origin connections per second | CPU µs per request | RSS KB |
|---|---|---|---|---|---|---|
| `slow-128` | `base` | 614 | 0 | 0 | 65.10 (55.34–68.36) | 21,536 (20,352–22,592) |
| | `new` | 614 | 0 | 0 | 58.59 (55.34–65.10) | 20,896 (20,560–22,544) |
| `slow-256` | `base` | 1,229 | 6 (5.6–5.8) | 0 | 61.85 (52.08–68.36) | 27,488 (25,952–30,400) |
| | `new` | 1,229 | 0 (0–0.2) | 0 | 60.22 (56.97–60.22) | 30,624 (29,552–30,624) |
| `mixed` | `base` | 1,229 (1,229–2,714) + 38,424 (80–38,693) | 40 (4–40) | 0 (0–652) | 25.02 (24.85–245.53) | 24,272 (19,040–34,224) |
| | `new` | 1,229 (1,208–1,229) + 36,637 (35,018–38,167) | 2 (0–4) | 0 (0–3) | 25.29 (25.23–26.04) | 28,976 (28,896–29,792) |

- **The churn win holds:** one origin with 128 in flight opens no connections with either build, and with 256 in flight `new` opens 0–1 in 5 s against `base`'s 28–29 (the 5 a second of the Linux run): at 256 entries the in-flight ones no longer fill the total.
- **Two origins no longer evict each other's connections:** in rounds 1 and 3 of `mixed`, `base` reopened 40 slow-origin connections a second, because the fast origin's 8 idle connections took 8 of the 256 the slow origin's in-flight connections already filled; `new` reopened at most 8 in 5 s (round 3) and kept the fast origin's connections (15 new in round 1's 5 s, 0 in round 3).
- **CPU per request** is within spread in every shape. **RSS** after the run is 1–3 MB higher with `new` at 256 in flight: the connections stay open instead of being closed and reopened, and the trim closes them 500 ms after load falls.

## Conclusions

- **Capacity:** an instance now serves `VANGUARD_MAX_CONNECTIONS` client connections, 1,024 by default, across its cleartext and HTTPS listeners; 4,096 were held open on one worker in every run without an error. It was 128 per listener.
- **Memory per idle connection** is 12.4 KB (HTTP/1.1), 19.0 KB (HTTPS) and 25.3 KB (h2c), from 35.3, 41.8 and 29.5 KB: the request pipeline's state is no longer kept in every idle HTTP/1.1 connection, and HTTP/2 clients no longer pin upstream read buffers. What remains is mostly Hyper's, h2's and rustls's fixed buffers, which have no settings. An instance's memory is base (about 9.3 MB with one worker, 7.6 MB of it the binary) + 0.2–0.43 MB per worker + those amounts per open connection.
- **CPU per request is unchanged** within spread on every forwarding path.
- **Upstream churn:** one origin may now keep up to 256 idle connections per worker, which removed the 333–922 reconnects a second seen with 128–256 requests in flight, and only idle connections count against that 256, so a busy origin no longer makes another origin's connections close (40 reconnects a second to 0–2 in the macOS re-run); the hello now shares its connection's first write (4 µs less per new connection).
- Rerun on a quiet Linux host with the load generator on another machine before quoting saturated throughput; memory and CPU per request are the robust results here.
