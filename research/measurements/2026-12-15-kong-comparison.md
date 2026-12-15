# Kong Comparison (2026-12-15)

Task 7.3: Vanguard against Kong 3.9.5 on the same host with equivalent routing and traffic.

## Setup

| Item | Value |
|---|---|
| Kong | 3.9.5 (`docker.io/library/kong:3.9`, Ubuntu 24.04, glibc 2.39), DB-less with `2026-12-15-kong-comparison.kong.yml`, one nginx worker, access log off, admin listener off |
| Vanguard | `6265257`, aarch64 Linux release build (fat LTO, `opt-level = "s"`), one worker, `RUST_LOG=warn`, admin off, routes from the bench database |
| Placement | Both gateways, the upstream (`vanguard-loadgen serve`, 256-byte response), and the load generator in one container (4 vCPUs) on an Apple M4 Pro, all on loopback; only the gateway under load is busy |
| Routing | `/plain` to an HTTP/1.1 upstream; `/gplain` to the same upstream over h2c (Kong: a `grpc` service and route on an `http2` listener; Vanguard: a `grpc://` replica) |
| Load | HTTP/1.1 at 32 connections; h2c at 4 connections × 8 streams with `content-type: application/grpc`. 1 s warmup, 5 s measured, three rounds alternating gateways |
| Script | `2026-12-15-kong-comparison.sh` (run inside the Kong image with this directory mounted at `/opt/vg`, plus the Linux `vanguard-proxy` and `vanguard-loadgen` builds) |

## Results

| Workload | Vanguard rps (p50 / p99 µs) | Kong rps (p50 / p99 µs) |
|---|---|---|
| HTTP/1.1, round 1 | 76,970 (387 / 929) | 57,178 (526 / 1,132) |
| HTTP/1.1, round 2 | 93,779 (331 / 545) | 51,800 (573 / 1,303) |
| HTTP/1.1, round 3 | 95,728 (322 / 556) | 56,225 (531 / 1,166) |
| h2c gRPC, round 1 | 73,840 (415 / 755) | 45,672 (657 / 1,438) |
| h2c gRPC, round 2 | 73,995 (411 / 833) | 44,710 (678 / 1,397) |
| h2c gRPC, round 3 | 74,302 (409 / 797) | 45,958 (656 / 1,349) |

| Memory (PSS, all processes) | Vanguard | Kong (nginx master + worker) |
|---|---|---|
| Idle, routes loaded | 5,870 KB | 113,122 KB |
| After the three rounds | 6,701 KB | 176,892 KB |

- On one worker, Vanguard served 1.61× Kong's HTTP/1.1 throughput (88,826 against 55,068 rps on average) and 1.63× its h2c throughput (74,046 against 45,447), with lower p50 and p99 in every round.
- Vanguard used about 19× less memory idle and 26× less after load.
- Kong reported 32 errors per HTTP/1.1 run and 279–313 per h2c run; Vanguard reported none. The likely cause is nginx closing connections at its per-connection request limits (`keepalive_requests`, `http2_max_requests`, 1,000 by default), which the load generator counts as errors on in-flight requests. This was not investigated further.
- Kong ran without plugins here. Both gateways' plugin costs are measured separately (`2026-12-15-plugin-dispatch.md` for Vanguard).
