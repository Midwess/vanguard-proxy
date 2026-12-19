# Memory Targets Since jemalloc

## Problem

The approved memory targets (`design.md`, "Memory Budget"): ready idle at most 8 MB RSS, peak at most 50 MB, and at most 8 MB by the first one-second sample after a burst drains, with one worker. The 2026-12-15 acceptance run met all three with glibc and `malloc_trim` (ready 6.8 MB, 1 s after drain 7.7–7.8 MB). Measured again on 2026-12-17 on Linux (`research/measurements/2026-12-17-cost-budget.md`), with the same burst, neither the branch start (`aaa0411`) nor `gateway-0.2.0` meets the idle or the post-burst target. Peak is well within its target (18–20 MB).

## Verified Facts

All one worker, proxy only, release builds, aarch64 Linux (glibc 2.36) in a local container; medians of three rounds; values in KB.

| Sample | `aaa0411` | `gateway-0.2.0` | Target |
|---|---|---|---|
| Ready idle `VmRSS` (anon / file) | 8,312 (1,376 / 6,940) | 9,028 (1,468 / 7,564) | ≤ 8,192 |
| Peak `VmHWM` (2026-12-15 burst) | 18,424 | 19,288 | ≤ 51,200 |
| 1 s after drain `VmRSS` | 16,112 (12,448–16,992) | 15,128 (14,196–17,692) | ≤ 8,192 |
| 8 s after drain `VmRSS` | 10,404 | 11,380 | |

- **Ready idle is file-backed.** 6.9 MB (`aaa0411`) and 7.6 MB (now) of the ready RSS are the binary's pages, against 6.0 MB in the 2026-12-15 record. Anonymous memory at ready is 1.4–1.5 MB. The growth since `aaa0411` (+0.6 MB file, +0.1 MB anonymous) comes with the 0.2.0 features (signing with `ring` at `opt-level` 3, middleware, versioned rules); it is not separated further here.
- **The one-second miss is jemalloc's page decay.** Hero's `lean` profile returns freed pages after `dirty_decay_ms:1000`, which purges gradually, so one second after the drain most of the burst's pages are still resident (anonymous 5.4–11.9 MB). With `_RJEM_MALLOC_CONF=dirty_decay_ms:250` the 1 s sample is 11.0–11.3 MB, and with `dirty_decay_ms:0` 10.8–11.2 MB; both are already flat at 1 s. `dirty_decay_ms:0` cost throughput in two of three rounds (h1 33.6–50.1k against 45.9–51.7k rps); `250` did not measurably.
- **The floor after a burst is above ready.** Even with decay 0, 3.2–3.6 MB anonymous stays after the drain, against 1.5 MB at ready: about 2 MB of state the burst created and kept (the pool keeps the most recent connection per origin for 30 s; allocator metadata and retained extents are not broken down here).
- `memory.rs` still trims glibc every 250 ms while idle; with jemalloc as the global allocator it was expected to matter little and "stays until a new measurement decides". No measurement since the allocator change had checked the targets.
- Open client connections are now the largest variable cost, and a separate one from these targets (`research/measurements/2026-12-17-connection-capacity.md`): an idle HTTP/1.1 connection costs 12.4 KB of RSS, HTTPS 19.0 KB and h2c 25.3 KB, so the default limit of 1,024 connections adds up to about 26 MB. After 4,096 idle connections close, jemalloc's live bytes (`stats.allocated`) are back to about 1 MB at once, and its resident bytes fall from 101–166 MB to 12–13 MB within two seconds and stay there (a scratch build logging `hero::allocator::stats` every 250 ms); RSS three seconds after is 16–24 MB. About 11 MB above live data stays resident after such a peak: allocator metadata and pages not yet purged, not connection state.
- With several instances from the same binary on one kernel, file pages are shared: four one-worker gateways measured 3.65 MB proportional set size each (2.1 MB anonymous). One instance alone is 8.7 MB PSS.

## musl follow-up, 2026-12-19

Compared the published ARM64 gateway at `0c35727` with the working tree's static
`aarch64-unknown-linux-musl` binary (rustc 1.100.0, rust-lld, Zig for ring,
portable CPU, default features, release opt-level 3, fat LTO, stripped).
The former uses glibc and jemalloc with neoverse-n1 tuning. This compares the
whole build, including CPU settings. Both ran one worker with admin enabled
in the same four-vCPU Linux ARM64 Mocker container on a 12-core Apple Silicon
host. PostgreSQL 18 and a Node 22 SDK replica ran separately.

Three fresh processes per build, in order ABBAAB. Sample Linux /proc status
after two seconds, then send 1,600 HTTP/1.1 GET requests on 32 concurrent
keep-alive connections, each returning 15 bytes through a signed connection.
Sample again one and eight seconds after drain. Medians with ranges in KiB.

| Metric | Published | musl |
|---|---:|---:|
| Ready RSS | 11,492 (11,468-11,500) | 8,536 (8,532-8,544) |
| Peak VmHWM at 1 s | 13,984 (12,820-14,168) | 10,964 (10,732-11,112) |
| RSS at 1 s | 13,072 (12,820-13,220) | 8,964 (8,936-9,004) |
| RSS at 8 s | 12,308 (11,992-12,312) | 8,644 (8,636-8,700) |

Median throughput was 8,395 (7,684-8,654) and 8,437 (8,194-9,022) requests/s
respectively. Median per-run p50/p99 was 2.24/13.58 ms and 2.45/19.11 ms.
The short burst includes connection setup. The 8 MiB target remains open.
The next check is the original mixed HTTP, gRPC and slow-upstream workload
on the native image, including a separate size-optimized run.

## Open Questions

- Does the deployment platform share file pages between instances (same host kernel and image layer), or does each instance pay the whole binary? On separate VMs it pays it.
- Which part of the 2 MB post-burst floor is the pool's 30 s connection, which is jemalloc's retained metadata, and which is buffers kept by connection or worker state?
- Is the one-second target still the right acceptance point with jemalloc, or should it be stated at a later sample (3 s) together with a lower decay time?

## Next Useful Investigation

1. Rebuild with `#[hero::main(memory = "lean", decay_ms = 250)]` and rerun `2026-12-17-cost-budget.sh burst idle paths` against the current build: confirm the 1 s sample falls to the 3 s value and that CPU per request on the forwarding paths stays within spread.
2. Break down the post-burst floor with jemalloc stats (`hero::allocator::stats`) before and after the burst, and with the pool's last-connection keepalive set to 0 in a scratch build.
3. Measure the binary's resident text: `cargo bloat` on the release binary and a startup page-in trace, to see which crates the 7.6 MB of file-backed pages come from; compare with the 2026-12-15 build.
4. Then restate the targets in `design.md` with the measured values, or recover them; record the decision here and remove this note.
