# Gateway Signing (2026-12-17)

Measurements for `gateway-signing` tasks 7.1 to 7.5: what one ed25519 signature per hop costs the gateway, what verifying costs an app, end to end against the previous build, and whether building `ring` at `opt-level` 3 pays for itself.

**Read the caveat first.** The host was shared for the whole session: a virtual machine, other builds and an IDE, with a 1-minute load average of 5.2 to 11.3 during the micro benchmark and the chain rounds (3.2 to 3.6 during the app rounds). Each end-to-end round ran the three builds back to back, so load drift hits them alike, but the same build and route still varies between rounds by 10 to 40% in throughput and by up to 25 µs at the 1-connection p50. The per-call costs (micro benchmark) are stable to a few percent and carry the conclusions; the end-to-end tables bound the effect and show its direction. Rerun the script on a quiet host before quoting saturation throughput.

## Setup

| Item | Value |
|---|---|
| Builds | Previous build: `46a5c10` (trusted-client-ip, the integration branch before this change). This change: `2b7a05f` plus the `ring` profile override, built twice: `o3` (`[profile.release.package.ring] opt-level = 3`, as committed) and `s` (the same tree with `--config 'profile.release.package.ring.opt-level="s"'`, ring at the workspace level) |
| rustc | 1.100.0, `aarch64-apple-darwin`, the workspace `release` profile (fat LTO, one codegen unit, `opt-level = "s"`); the load generator at `opt-level` 3 |
| Machine | Apple M4 Pro, 12 cores, 48 GB, macOS (Darwin 27.2.0), shared as described above |
| Gateway | One worker, admin enabled, `RUST_LOG=warn`, one database (`vanguard_sign_bench`, migrated to `m20261216_000004`) on the throwaway PostgreSQL 18.1 cluster, a fresh process per build and round |
| Routes | Consumer `bench`: `/plain` (chain off), `/mw1`, `/mw2`, `/mw4` (chains of 1, 2 and 4 named middleware m1–m4 provided by `bench-mw`), to one `vanguard-loadgen serve --body-bytes 256` replica |
| Provider | `cargo run --release -p vanguard-sdk --example approve` of each build (one pass-through Axum layer, multi-threaded Tokio). The previous build's example only serves callbacks (registered with curl); this change's registers itself and verifies every callback with `GatewayVerifier` |
| Load | `vanguard-loadgen` sending `authorization: Bearer bench`: 1 connection (latency) and 32 connections (throughput), 1 s warmup, 5 s measured; three rounds, the three builds in turn within each round |
| Script | `2026-12-17-gateway-signing.sh` next to this file (`MODE=chain` for 7.3, `MODE=app` for 7.4) |

## Per call (7.2)

`proxy/src/signing/mod.rs`, included unchanged into a scratch release binary (stand-ins for the two proxy types it names), with a counting global allocator; the SDK through its public API, its verifier built from a registration answered by a stand-in admin. Each case: 7 samples of 20,000 calls; the table shows the minimum and median ns per call over two runs of three rounds each (six rounds per build), runs alternating `s` and `o3`. Header values are 6 to 24 bytes; the forward is `GET` with a 33-byte path.

| Case | ring at `s`: min (median) ns | ring at `o3`: min (median) ns | Allocations per call |
|---|---|---|---|
| `SigningKey::from_row` (once per snapshot) | 10,290–10,585 (10,308–10,908) | 6,912–8,034 (6,944–8,392) | 0 |
| Sign a forward, `h` empty | 11,017–11,183 (11,042–11,714) | 7,617–8,974 (7,675–9,310) | 1 |
| Sign a forward, `h` with 1 name | 11,246–11,497 (11,270–12,077) | 7,830–9,224 (7,885–9,575) | 1 |
| Sign a forward, `h` with 4 names | 11,383–11,616 (11,398–12,147) | 7,983–9,715 (8,050–9,991) | 1 |
| Callback: SHA-256 of a 512-byte body and sign | 11,482–11,751 (11,536–12,515) | 8,090–9,954 (8,146–10,312) | 1 |
| Callback: SHA-256 of an 8 KiB body and sign | 13,910–14,300 (13,977–15,100) | 10,625–12,558 (10,677–13,543) | 1 |
| SDK `verify` (forward, `h` with 1 name) | 25,453–26,630 (25,551–27,280) | 20,685–25,292 (20,702–27,020) | 8 |
| SDK `verify_callback` (512-byte body) | 25,595–26,823 (25,683–27,412) | 20,974–24,761 (21,104–25,264) | 5 |

- One signature costs 11.0–11.5 µs with ring at `s` and 7.6–8.0 µs at `o3` in the quieter rounds (the 9 µs `o3` minimums come from the round with the highest load): ring at `opt-level` 3 takes about 30% less time per signature and about 20% less per verification. The coordinator's earlier scratch measurement on this host, 13.9–14.6 µs and 8.5–9.5 µs, points the same way with a wider gap.
- `h` and the body hash add little: about 0.4 µs for four names, and SHA-256 about 0.3 µs per KiB of callback body.
- Signing makes exactly one allocation, the header value. The signed text is built in a reused per-worker buffer.
- The SDK's allocations are the rebuilt signed text and the owned strings of `VerifiedGatewayRequest`.

## End to end (7.3)

All 216 load runs answered `200` with no errors. Each cell lists rounds 1, 2, 3 as rps (p50 / p99 µs). Load average at the start of the rounds: 5.2, 8.3, 6.6.

**1 connection**

| Route | Previous build | This change, ring `s` | This change, ring `o3` |
|---|---|---|---|
| `/plain` | 14,214 (61 / 163); 13,238 (68 / 198); 13,458 (69 / 148) | 10,714 (88 / 216); 11,196 (84 / 187); 14,008 (69 / 148) | 10,800 (82 / 238); 14,456 (66 / 119); 14,840 (64 / 146) |
| `/mw1` | 6,678 (140 / 362); 7,935 (120 / 243); 7,644 (127 / 235) | 5,782 (164 / 290); 5,389 (179 / 290); 6,616 (147 / 267) | 5,773 (165 / 298); 5,500 (172 / 314); 7,205 (134 / 256) |
| `/mw2` | 5,370 (177 / 379); 5,539 (158 / 408); 6,877 (138 / 251) | 4,008 (240 / 383); 3,382 (295 / 449); 4,385 (221 / 377) | 4,134 (233 / 374); 3,611 (271 / 450); 4,779 (202 / 352) |
| `/mw4` | 4,027 (235 / 462); 3,525 (270 / 609); 3,353 (285 / 585) | 2,273 (425 / 652); 2,058 (467 / 728); 2,623 (371 / 559) | 2,709 (357 / 594); 1,823 (506 / 990); 2,886 (337 / 527) |

**32 connections** (saturation of the one gateway worker; noisy on this host)

| Route | Previous build | This change, ring `s` | This change, ring `o3` |
|---|---|---|---|
| `/plain` | 33,025 (978 / 1,248); 28,877 (1,082 / 1,608); 38,122 (854 / 1,020) | 18,776 (1,624 / 3,246); 17,096 (1,850 / 2,483); 28,013 (1,147 / 1,439) | 25,374 (1,255 / 1,640); 20,824 (1,514 / 2,159); 30,829 (1,038 / 1,326) |
| `/mw1` | 18,443 (1,700 / 2,801); 15,412 (2,018 / 3,326); 23,236 (1,395 / 1,655) | 8,264 (3,472 / 12,302); 14,590 (2,210 / 2,572); 16,183 (1,995 / 2,309) | 15,464 (2,074 / 2,501); 10,999 (2,924 / 3,671); 18,390 (1,761 / 2,055) |
| `/mw2` | 16,914 (1,900 / 2,352); 13,990 (2,264 / 3,046); 17,699 (1,816 / 2,161) | 5,973 (4,832 / 17,519); 9,736 (3,312 / 3,802); 10,626 (3,013 / 3,561) | 10,994 (2,846 / 4,042); 8,291 (3,859 / 4,897); 12,394 (2,567 / 3,130) |
| `/mw4` | 9,313 (3,221 / 5,729); 9,487 (3,386 / 4,079); 11,274 (2,852 / 3,336) | 4,283 (7,328 / 11,234); 6,147 (5,192 / 5,961); 6,226 (5,140 / 5,821) | 5,167 (6,128 / 8,023); 5,891 (5,391 / 6,708); 6,504 (4,903 / 5,737) |

Reading them against the per-call costs:

- **Plain forwarding, 1 connection.** One signature (8–11 µs) is within the round-to-round spread of the p50 (previous build 61–69 µs; this change 64–88 µs). Round 3, the quietest, shows 69 µs for the previous build and 64–69 µs for this change. Not separable here.
- **Middleware, 1 connection.** Each middleware adds a signed callback and an SDK verification in the provider, about 8 + 21 µs at `o3`, and the forward one more signature. The p50 grows with the chain: +7 to +59 µs for one middleware and +52 to +236 µs for four, against the previous build in the same round. The expected `o3` cost for four is 5 × 8 + 4 × 21 ≈ 125 µs of CPU on the request path; the measured spread brackets it.
- **Saturation.** At 32 connections the one gateway worker is the bottleneck, and signing is CPU on that worker. `/plain` drops from 29–38k rps to 21–31k at `o3` and 17–28k at `s`; `/mw4` from 9–11k to 5–6.5k. The `o3` build is ahead of `s` on `/plain` in all three rounds (by 10–35%); on the middleware routes the two overlap.
- **Allocation and work besides the signature** (the ingress strip, moving the `Connection` options pass, `RequestSigning` in the head) do not show up next to the signature cost.

**Memory** (gateway, per build over the three rounds): `ps` RSS after the load 16.0–16.1 MB (previous), 16.4–16.6 MB (`s`), 16.3–16.4 MB (`o3`); maximum RSS 17.09–17.22, 17.19–17.33 and 17.25–17.37 MB; peak footprint 8.65–8.77, 8.54–8.68 and 8.55–8.67 MB. The differences are within about 0.5 MB and overlap in footprint; no memory effect is claimed.

**Startup.** Parsing the key with the snapshot (`SigningKey::from_row`) costs 7–10 µs once per loaded revision, plus one `name@version` string per service; it is not separable from the snapshot read in the gateway's startup.

**Binary size** (`vanguard-proxy`, stripped): previous 8,307,104 bytes; `s` 8,290,424; `o3` 8,339,912 (+49,488 bytes for ring at `opt-level` 3, +32,808 against the previous build).

## SDK side (7.4)

An app built with the SDK (a scratch binary: `GET /fwd` answers 256 bytes on a multi-threaded Tokio runtime; it registers itself and builds its verifier from the registration) behind the `o3` gateway, three modes in turn each round: no verification (`plain`), `GatewayVerifier::layer()` (`layer`), and the layer with the replay cache sized as the measured peak rate times 40, `with_replay_cache(1,240,000)` (`cache`). Load average 3.2–3.6. Each cell lists rounds 1, 2, 3; RSS is the app's after the load.

| Mode | 1 connection: rps (p50 / p99 µs) | 32 connections: rps (p50 / p99 µs) | App RSS |
|---|---|---|---|
| `plain` | 14,704 (64 / 144); 14,553 (64 / 156); 14,708 (64 / 142) | 28,100 (1,143 / 1,448); 30,736 (1,047 / 1,292); 30,634 (1,050 / 1,312) | 4.5–4.6 MB |
| `layer` | 10,452 (91 / 185); 10,384 (91 / 191); 10,596 (91 / 179) | 29,574 (1,059 / 1,392); 30,182 (1,041 / 1,345); 30,274 (1,040 / 1,319) | 5.0–5.1 MB |
| `cache` | 10,478 (91 / 188); 10,481 (91 / 186); 10,642 (91 / 183) | 30,242 (1,040 / 1,317); 28,133 (1,048 / 3,063); 29,131 (1,040 / 2,561) | 44.4–45.1 MB |

- Verification adds 27 µs to the 1-connection p50 (64 → 91 µs in every round), one ed25519 verification and the parse; the replay cache adds nothing measurable to latency.
- At 32 connections the app has spare cores and the single gateway worker is the bottleneck, so throughput does not change.
- The replay cache held every signature it accepted, about 240,000 in a run, which cost about 39 MB: about 160 bytes per live entry (the set, the expiry heap, and the allocator keeping the memory of earlier growth). At its sized capacity (peak rate times 40) a busy replica would hold proportionally more. HERO.md says to size it; this is the memory to budget.

## Profile (7.5)

samply is not installed on this host; macOS `sample` was used instead, on the `o3` build at 32 connections for 4 s (`/plain`) and 4 s (`/mw4`), and on the `approve` provider for 3 s during `/mw4`.

- **Gateway worker, `/plain`** (2,901 samples, the worker busy in all but 49): ring's ed25519 signing frames at the top of the stack, `fe_mul_impl` 288, `fe_loose_invert` 224, `table_select` 80, `sha512_block_data_order_hw` 32, `x25519_sc_reduce` 23, `ge_madd` 21, `x25519_sc_muladd` 7, together about 675 samples (23%), behind only the socket calls (`writev` 801, `__recvfrom` 714). `HeaderValue::from_maybe_shared` (the header value check) has 10.
- **Gateway worker, `/mw4`** (2,932 samples): the same frames total about 1,015 (35%): `fe_mul_impl` 459, `fe_loose_invert` 296, `table_select` 133, SHA-512 63, `ge_madd` 39.
- **Provider, `/mw4`**: verification is its largest non-idle work: `fe_mul_impl` 364, `ge_p2_dbl` 172, `fe_loose_invert` 72, `x25519_ge_double_scalarmult_vartime` 72, `x25519_ge_frombytes_vartime` 65.

The cost is the cryptography itself: nothing around it (formatting the fields, the allocation, base64, the header check) appears among the hot frames. The remaining lever is ring's optimization level, which this change takes.

## Conclusions

- Signing costs one ed25519 signature per hop, 7.6–8.0 µs with ring at `opt-level` 3 on this machine, one allocation, and nothing else visible. Saturated single-worker throughput falls by about a fifth for plain forwarding (median 33.0k to 25.4k rps) and by about 40% with four middleware (9.5k to 5.9k), where every hop is signed and every callback is verified by the provider.
- Keep `[profile.release.package.ring] opt-level = 3`: about 30% less per signature and 20% less per verification, ahead on saturated plain forwarding in every round, for 49 KB of binary and no measured memory change. The published image already builds everything at `opt-level` 3 (`Dockerfile`, `OPT_LEVEL`); the override makes the workspace build match for ring, and keeps ring at 3 if the image is built with `OPT_LEVEL=s`.
- An app pays about 27 µs per request to verify. The replay cache costs no latency but about 160 bytes per live entry.
