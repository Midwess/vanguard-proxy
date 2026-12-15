# Plugin Dispatch Overhead (2026-12-15)

Measurements for `implement-proxy-end-to-end` task 3.9. They cover the cost of having all seven built-in plugin handlers registered while a route has none enabled, and the cost of enabling all seven on a route.

## Setup

| Item | Value |
|---|---|
| Baseline | `662bd53`: forwarding done; only `correlation-id` and `request-size-limiting` handlers registered |
| Candidate | `01fc8ca`: all seven handlers registered in Kong priority order |
| rustc | 1.100.0, `aarch64-apple-darwin`, default `release` profile |
| Machine | Apple M4 Pro, 12 cores, macOS (Darwin 27.2.0) |
| Gateways | Both running at once, 1 worker each, admin enabled, `RUST_LOG=warn`. Baseline on `:18010` with database `vanguard_proxy_bench_base`, candidate on `:18000` with `vanguard_proxy_bench` (same schema) |
| Upstream | `vanguard-loadgen serve`, 256-byte response, HTTP/1.1 and h2c |
| Routes | `/plain` (HTTP/1.1 replica) and `/gplain` (`grpc://` replica) with no plugins, on both gateways. On the candidate only, `/all` and `/gall` with all seven plugins enabled on the route |
| Enabled configs | `correlation-id` with `echo_downstream`; `cors` allowing `https://app.example`; `ip-restriction` allowing `127.0.0.1` and `::1`; `request-size-limiting` 128 MB; `rate-limiting` `second: 1000000000`; `request-transformer` and `response-transformer` each adding one header |
| Load | `tools/loadgen` on the same host, with `origin: https://app.example` on every request. HTTP/1.1 uses 32 connections; h2c uses 4 connections × 8 streams. 1 s warmup, 5 s measured, three rounds in rotated order (base/off/on, off/on/base, on/base/off) |
| Local answer | `GET /nomatch`, which gets a `404` from the router |

Each enabled request did the full work: the smoke response carried `kong-request-id`, `vary`, `access-control-allow-origin`, five rate-limit headers, and the added `x-added` header. There were no errors and every status was as expected in every run. Load generator, gateways, and upstream share the host's cores, and the single gateway worker saturates in this closed loop. Worker CPU per request is therefore about 1/rps.

## Results

Mean of three rounds. The range is min–max across rounds. Latencies are in µs.

| Workload | rps mean (range) | p50 | p99 | µs per request |
|---|---|---|---|---|
| HTTP/1.1 forward, baseline | 44,744 (43,802–45,527) | 715–741 | 871–899 | 22.35 |
| HTTP/1.1 forward, all registered, none enabled | 43,967 (43,451–44,615) | 728–744 | 885–934 | 22.74 |
| HTTP/1.1 forward, all seven enabled | 41,535 (41,162–41,886) | 778–787 | 924–952 | 24.08 |
| h2c forward, baseline | 72,632 (71,261–73,416) | 435–447 | 610–623 | 13.77 |
| h2c forward, all registered, none enabled | 71,282 (70,921–71,746) | 445–448 | 623–660 | 14.03 |
| h2c forward, all seven enabled | 60,993 (60,585–61,292) | 521–527 | 725–759 | 16.40 |
| HTTP/1.1 local `404`, baseline | 93,261 (91,619–94,530) | 341–351 | 418–460 | 10.72 |
| HTTP/1.1 local `404`, candidate | 93,120 (92,429–94,091) | 342–351 | 429–434 | 10.74 |

| Memory (macOS) | Baseline | Candidate |
|---|---|---|
| Ready RSS after registration | 13,472 KB | 14,000 KB |
| RSS after the runs | 18,528 KB | 19,024 KB |
| Maximum RSS / peak memory footprint | 19,136,512 / 8,585,720 bytes | 19,726,336 / 8,700,384 bytes |
| Release binary | 15,577,376 bytes | 16,406,352 bytes |

## Findings

- **Registered but disabled:** forwarding costs about 0.4 µs (HTTP/1.1, +1.7%) and 0.26 µs (h2c, +1.9%) more per request. The ranges overlap. The candidate was slower in all three HTTP/1.1 rounds and in two of three h2c rounds, so the cost is small but probably real. Local `404`s are unchanged, because the router answers before `Access` runs.
- **All seven enabled:** +1.3 µs per request on HTTP/1.1 (−5.5% throughput) and +2.4 µs on h2c (−14.4%) compared with disabled.
- A `sample` profile of the candidate under h2c (4 s each, `/gplain` vs `/gall`) puts most of the enabled cost in h2 HPACK encoding of the added response headers. Top-of-stack samples went from 19 to 51 for `hpack::Table::index`, from 11 to 31 for `Encoder::encode`, and from 0 to 49 for `Header::value_eq`; `huffman::encode` reached 19. `kong-request-id` and `ratelimit-remaining` change on every response, so the dynamic table cannot reuse them. `HeaderMap` insert and growth also rose: `hash_elem_using` went from 11 to 38, with `try_insert2`, `find`, and `try_grow` appearing. Allocation went from 41 to 73 samples.
- Both profiles also show `tracing::Span::log`, `Span::record_all`, and `env_logger::Logger::enabled`, about 140 samples per 4 s, which is comparable to the whole plugin cost. `actix-codec` (admin) enables `tracing`'s `log` feature, and feature unification then makes every h2 span call into the `log` facade even though `RUST_LOG=warn` filters the records. Recorded in `research/hard-problems/pipeline-dispatch-overhead.md`.

## Reproduce

`2026-12-15-plugin-dispatch.sh` (next to this file) starts the upstream and both gateways, makes the registrations listed above, and runs the three rotated rounds. Its header lists the inputs it needs: both gateway binaries, `vanguard-loadgen`, a log directory, and the database server URL. Profiles came from `sample <pid> 4` during an 8 s run against the candidate alone.
