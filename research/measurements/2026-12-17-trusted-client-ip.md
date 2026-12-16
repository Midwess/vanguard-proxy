# Trusted Client IP (2026-12-17)

Measurements for `trusted-client-ip` tasks 6.1 to 6.3: forwarding through one gateway worker with the client IP resolved at ingress, against the previous build, and the cost of the `X-Forwarded-For` walk alone.

**Read the caveat first.** The host was shared for the whole session: a QEMU x86 virtual machine using about one core, an IDE, a browser and the window server, with a 1-minute load average between 2.7 and 8.1 at the start of the rounds and spikes within them. The same build and case varies between rounds by more than any difference between the builds, so the HTTP numbers below bound the effect rather than measure it. The cost of the walk itself comes from a per-call timing of the same source (The walk alone), and the end-to-end comparison from a quieter alternating A/B (1-connection A/B).

## Setup

| Item | Value |
|---|---|
| Builds | Previous build: `7c891ca` (named-middleware, the integration branch before this change). This change: `7d13dc5`; the later commits change only documentation |
| rustc | 1.100.0, `aarch64-apple-darwin`, the workspace `release` profile (fat LTO, one codegen unit, `opt-level = "s"`); the load generator at `opt-level` 3 |
| Machine | Apple M4 Pro, 12 cores, 48 GB, macOS (Darwin 27.2.0), shared as described above |
| Gateway | One worker, admin enabled, `RUST_LOG=warn`, one database (`vanguard_tcip_bench`, migrated to `m20261216_000003`) on the throwaway PostgreSQL 18.1 cluster, a fresh process per case |
| Routes | `/fwd` to one `http://127.0.0.1:19000/` replica, `/grpc` to one `grpc://127.0.0.1:19000/` replica (h2c), both served by `vanguard-loadgen serve --body-bytes 256` |
| Load | `vanguard-loadgen`: HTTP/1.1 with 1 and 32 connections to `/fwd`, h2c with 4 connections × 8 streams to `/grpc`; 1 s warmup, 5 s measured; two runs of three rounds, every case once per round in the order of the tables |
| Trust list | `VANGUARD_TRUSTED_IPS=127.0.0.1,127.0.0.2` for the trusted cases (the load generator connects from `127.0.0.1`), so the two-element header walks two elements |
| Script | `2026-12-17-trusted-client-ip.sh` next to this file |

Cases. Each header case runs on both builds with identical traffic; the previous build forwards the header without reading it, so a pair differs only in the walk and the two log fields:

| Case | Build | `VANGUARD_TRUSTED_IPS` | `X-Forwarded-For` sent | Elements walked |
|---|---|---|---|---|
| `base-none` / `empty-none` | previous / this change | unset | none | 0 (one emptiness check) |
| `base-one` / `one` | previous / this change | unset / trusted | `203.0.113.7` | 1 |
| `base-two` / `two` | previous / this change | unset / trusted | `203.0.113.7, 127.0.0.2` | 2 |
| `base-worst` / `worst` | previous / this change | unset / trusted | a 30 KiB prefix (14 KiB over h2c, whose header list is capped at 16 KiB) and 20 elements `127.0.0.2` | 16 (the bound) |

## Results

The script ran twice, three rounds each: run 1 with a load average of 6.0–7.5 at the start of its rounds, run 2 starting at 2.7 and rising to 8.1 when other work started on the host during its first round. All 144 load runs answered `200` with no errors.

Summary over both runs:

**HTTP/1.1, 1 connection**: median of six runs (min–max)

| Header | Previous build rps | This change rps | Previous build p50 µs | This change p50 µs |
|---|---|---|---|---|
| none | 13,027 (10,449–17,112) | 12,719 (9,159–17,538) | 68 (54–90) | 73 (53–99) |
| one element | 13,350 (8,511–16,370) | 11,234 (7,463–16,633) | 70 (58–108) | 82 (56–115) |
| two elements | 11,265 (5,524–17,704) | 11,140 (5,628–15,582) | 84 (53–148) | 81 (60–164) |
| worst | 10,604 (6,137–13,722) | 9,591 (5,942–13,599) | 89 (68–157) | 98 (68–143) |

**HTTP/1.1, 32 connections**: median of six runs (min–max)

| Header | Previous build rps | This change rps | Previous build p50 µs | This change p50 µs |
|---|---|---|---|---|
| none | 24,705 (22,070–42,324) | 26,180 (18,459–41,722) | 1,278 (770–1,436) | 1,183 (771–1,587) |
| one element | 26,847 (22,521–31,856) | 21,687 (18,884–26,429) | 1,166 (1,004–1,408) | 1,389 (1,129–1,562) |
| two elements | 18,221 (8,931–32,543) | 24,650 (7,974–30,673) | 1,502 (973–2,342) | 1,295 (1,028–2,617) |
| worst | 18,869 (11,908–23,693) | 15,194 (11,464–23,758) | 1,706 (1,362–2,144) | 1,822 (1,349–2,450) |

**h2c, 4 connections × 8 streams**: median of six runs (min–max)

| Header | Previous build rps | This change rps | Previous build p50 µs | This change p50 µs |
|---|---|---|---|---|
| none | 38,767 (28,373–71,253) | 40,241 (35,045–46,830) | 818 (448–939) | 787 (646–891) |
| one element | 38,389 (32,003–44,958) | 35,570 (25,471–50,301) | 821 (711–945) | 888 (632–1,009) |
| two elements | 32,373 (13,716–40,581) | 39,561 (14,102–46,800) | 935 (780–1,396) | 807 (682–1,485) |
| worst | 11,733 (8,146–16,580) | 11,972 (6,590–16,923) | 2,624 (1,996–3,709) | 2,725 (1,952–4,190) |

The differences go both ways and contradict each other: a one-element walk looks slower than the previous build in most rows, while a two-element walk, which does strictly more work, looks faster. Every gap between medians is smaller than the min–max spread of either build alone. Effects smaller than that spread, often 30% or more in throughput and 20 µs or more at p50 between rounds of one build, cannot be seen in these runs.

Per round, rps (p50 / p99 µs):

Run 1.

**HTTP/1.1, 1 connection**

| Header | Previous build: rps (p50 / p99) | This change: rps (p50 / p99) |
|---|---|---|
| none | 12,123 (69 / 238); 13,932 (67 / 134); 11,404 (81 / 194) | 9,159 (99 / 297); 11,875 (81 / 163); 11,989 (77 / 168) |
| one element | 8,511 (108 / 284); 14,008 (67 / 129); 10,256 (93 / 197) | 7,463 (115 / 357); 11,052 (81 / 188); 11,416 (83 / 168) |
| two elements | 17,704 (53 / 129); 12,448 (74 / 178); 10,083 (95 / 221) | 15,582 (60 / 118); 14,735 (64 / 119); 11,403 (83 / 181) |
| worst | 11,400 (83 / 170); 10,451 (91 / 163); 13,722 (68 / 145) | 10,279 (91 / 184); 8,904 (105 / 252); 13,599 (68 / 151) |

**HTTP/1.1, 32 connections**

| Header | Previous build: rps (p50 / p99) | This change: rps (p50 / p99) |
|---|---|---|
| none | 37,208 (805 / 1,967); 25,260 (1,254 / 1,898); 23,900 (1,303 / 2,151) | 26,683 (1,138 / 2,578); 25,677 (1,229 / 1,811); 18,459 (1,587 / 3,972) |
| one element | 27,511 (1,111 / 2,461); 29,099 (1,095 / 1,397); 22,521 (1,408 / 2,218) | 26,429 (1,129 / 2,592); 22,315 (1,392 / 2,481); 18,884 (1,562 / 3,184) |
| two elements | 32,543 (973 / 1,360); 26,010 (1,222 / 1,624); 21,325 (1,461 / 2,546) | 27,911 (1,141 / 1,471); 25,351 (1,267 / 1,584); 30,673 (1,028 / 1,442) |
| worst | 20,870 (1,521 / 1,945); 11,908 (2,144 / 8,994); 23,693 (1,362 / 1,652) | 21,274 (1,508 / 1,860); 16,329 (1,947 / 3,037); 23,758 (1,349 / 1,695) |

**h2c, 4 connections x 8 streams**

| Header | Previous build: rps (p50 / p99) | This change: rps (p50 / p99) |
|---|---|---|
| none | 48,917 (609 / 1,557); 39,020 (812 / 1,214); 28,373 (939 / 3,231) | 41,648 (698 / 1,770); 35,045 (891 / 1,539); 35,756 (880 / 1,415) |
| one element | 40,563 (734 / 1,728); 39,938 (781 / 1,376); 32,003 (945 / 1,888) | 50,301 (632 / 912); 38,394 (826 / 1,218); 29,556 (985 / 2,623) |
| two elements | 40,581 (780 / 1,196); 37,907 (822 / 1,421); 34,139 (914 / 1,580) | 42,126 (755 / 1,097); 37,934 (839 / 1,205); 46,800 (682 / 964) |
| worst | 14,596 (2,269 / 3,464); 8,146 (3,709 / 9,508); 16,580 (1,996 / 3,058) | 13,315 (2,430 / 4,105); 10,824 (2,942 / 5,479); 16,923 (1,952 / 3,036) |

Run 2.

**HTTP/1.1, 1 connection**

| Header | Previous build: rps (p50 / p99) | This change: rps (p50 / p99) |
|---|---|---|
| none | 17,112 (54 / 131); 16,981 (55 / 136); 10,449 (90 / 204) | 17,538 (53 / 124); 15,243 (61 / 140); 13,450 (70 / 140) |
| one element | 15,701 (58 / 137); 16,370 (58 / 134); 12,692 (74 / 156) | 16,550 (56 / 125); 16,633 (57 / 133); 10,550 (86 / 215) |
| two elements | 6,726 (120 / 480); 16,923 (55 / 130); 5,524 (148 / 547) | 7,578 (114 / 328); 10,877 (79 / 257); 5,628 (164 / 419) |
| worst | 10,492 (89 / 193); 10,716 (89 / 163); 6,137 (157 / 310) | 10,829 (74 / 294); 6,283 (143 / 335); 5,942 (124 / 512) |

**HTTP/1.1, 32 connections**

| Header | Previous build: rps (p50 / p99) | This change: rps (p50 / p99) |
|---|---|---|
| none | 42,324 (770 / 913); 22,070 (1,436 / 2,108); 24,151 (1,304 / 1,922) | 41,722 (771 / 991); 18,762 (1,485 / 4,902); 28,748 (1,124 / 1,406) |
| one element | 26,183 (1,221 / 1,674); 24,489 (1,291 / 1,744); 31,856 (1,004 / 1,258) | 20,251 (1,519 / 2,749); 23,639 (1,353 / 1,840); 21,059 (1,386 / 4,302) |
| two elements | 15,117 (1,636 / 9,386); 8,931 (2,342 / 24,650); 12,776 (1,544 / 23,327) | 7,974 (2,617 / 22,069); 23,950 (1,323 / 1,718); 18,899 (1,574 / 3,960) |
| worst | 16,073 (1,916 / 3,771); 20,234 (1,596 / 1,958); 17,505 (1,817 / 2,396) | 14,059 (1,698 / 13,059); 11,730 (2,406 / 6,842); 11,464 (2,450 / 7,122) |

**h2c, 4 connections x 8 streams**

| Header | Previous build: rps (p50 / p99) | This change: rps (p50 / p99) |
|---|---|---|
| none | 71,253 (448 / 636); 38,514 (824 / 1,231); 38,269 (828 / 1,222) | 46,830 (646 / 1,216); 39,773 (803 / 1,132); 40,710 (771 / 1,336) |
| one element | 44,958 (711 / 1,001); 36,840 (867 / 1,233); 35,945 (862 / 1,617) | 25,471 (1,009 / 4,490); 38,180 (834 / 1,200); 32,960 (942 / 1,622) |
| two elements | 30,608 (957 / 2,749); 13,716 (1,396 / 16,578); 23,847 (1,100 / 5,365) | 14,102 (1,485 / 14,259); 41,188 (776 / 1,099); 30,089 (972 / 2,312) |
| worst | 11,860 (2,621 / 4,939); 11,607 (2,627 / 5,550); 9,650 (3,235 / 7,315) | 13,121 (2,509 / 3,910); 8,362 (3,701 / 8,361); 6,590 (4,190 / 19,455) |

**Memory** (gateway process, both runs):

| Case | RSS after the run, KB (min–max of 6) | Peak memory footprint, bytes (min–max of 6) |
|---|---|---|
| `base-none` | 13,744–14,080 | 7,061,960–7,455,176 |
| `empty-none` | 13,712–13,936 | 7,258,568–7,815,624 |
| `base-one` | 13,856–14,176 | 7,307,720–7,782,856 |
| `one` | 13,776–14,000 | 7,193,032–7,700,936 |
| `base-two` | 13,840–14,144 | 7,209,416–7,733,704 |
| `two` | 13,648–13,936 | 7,111,112–7,619,016 |
| `base-worst` | 15,168–15,488 | 10,830,280–11,092,424 |
| `worst` | 15,040–15,440 | 10,928,584–11,321,800 |

The worst case raises RSS by about 1.4 MB and the peak footprint by about 3.7 MB on both builds alike: the 30 KiB request heads are buffered by Hyper and forwarded upstream, whether or not they are walked.

## The walk alone

`client_ip::resolve` from this change's source (`proxy/src/client_ip.rs`, included unchanged into a scratch binary), built with the workspace `release` profile, with a counting global allocator. Each case resolves the same request head (`host`, `user-agent` and the header shown) 2,000,000 times per sample, five samples per run, three runs; the trust list is `127.0.0.1,127.0.0.2`.

| Case | Client IP | ns per call (15 samples) | Allocations |
|---|---|---|---|
| Empty list, header present | the peer | 3.3–8.5 (median 4.2) | 0 |
| Untrusted peer, header present | the peer | 3.0–4.4 (median 3.2) | 0 |
| Trusted peer, no header | the peer | 13.1–13.7 | 0 |
| One element (`203.0.113.7`) | `203.0.113.7` | 33.5–35.7 | 0 |
| Two elements (`203.0.113.7, 127.0.0.2`) | `203.0.113.7` | 56.9–62.7 | 0 |
| Worst: 30 KiB prefix and 20 trusted elements | `127.0.0.2` (bound reached) | 309–320 | 0 |

Each usable element adds 21–25 ns (one element against none, two against one), mostly `IpAddr` parsing; the worst case reads 16 elements and stops, whatever the prefix length. Nothing allocates.

## 1-connection A/B

The same cases at 1 connection only, the builds alternating case by case for six rounds, after the host had quietened (load average 5.4 falling to 2.7): `base-none`, `empty-none`, `base-one`, `one` in each round. It ran from an equivalent scratch loop; the script's `MODE=ab` repeats the same sequence. Latency in µs.

| Case | p50 per round | p99 per round | rps per round | Errors |
|---|---|---|---|---|
| `base-none` | 53, 53, 53, 53, 53, 53 | 120, 122, 137, 113, 137, 123 | 17,615, 17,929, 17,067, 18,073, 17,414, 17,794 | 0 |
| `empty-none` | 53, 53, 53, 53, 53, 52 | 122, 109, 125, 125, 141, 121 | 17,646, 17,996, 17,535, 17,871, 17,569, 17,933 | 0 |
| `base-one` | 53, 53, 53, 53, 53, 53 | 128, 110, 111, 117, 146, 124 | 17,467, 17,917, 17,961, 17,703, 17,321, 17,810 | 0 |
| `one` | 53, 54, 53, 53, 53, 53 | 123, 119, 113, 142, 128, 110 | 17,673, 17,456, 17,849, 16,904, 17,679, 17,913 | 0 |

Paired by round, the p50 differences are 0, 0, 0, 0, 0 and −1 µs for an empty list against the previous build, and 0, 1, 0, 0, 0, 0 µs for a one-element walk against the previous build forwarding the same header. p99 moves by up to 30 µs between rounds of the same case.

## What the data supports

- **The walk is cheap and bounded.** 3–8 ns per request with the default empty list, about 34 ns for one forwarded element, 57–63 ns for two, and at most 320 ns for the worst header a trusted peer can send (the 16-element bound, whatever comes before it), with no allocation. Against about 24 µs of gateway work per forwarded request at saturation (about 42,000 rps on one worker, in run 2's first round here and in `2026-12-17-middleware-chain.md`), that is under 0.3% for one or two elements and about 1.3% in the worst case.
- **No difference is visible end to end.** In the quiet 1-connection A/B, p50 is 53 µs for every case, and the paired differences are at most 1 µs either way, the load generator's resolution. The saturation runs on the busy host vary by more between rounds of one build than between the builds, and their differences contradict each other (see Results).
- **Memory is unchanged.** RSS and the peak footprint overlap for every pair. `RequestHead` grows by one `IpAddr` per in-flight request, and the trust list is one shared allocation.
- **Decision:** keep the simple code. No speedup or slowdown is claimed beyond the per-call timing. Rerun `MODE=full` on a quiet host before quoting saturation throughput.
