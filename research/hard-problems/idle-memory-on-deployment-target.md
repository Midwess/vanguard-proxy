# Idle Memory on the Deployment Target

## Problem

design.md requires ready idle RSS ≤ 8 MB, peak ≤ 50 MB, and ≤ 8 MB one second after a burst drains. On Linux, ready idle (proxy only) and peak pass; the post-drain sample does not. macOS RSS counts shared system-library pages and is not comparable.

## Verified Facts

- At revision `2206f62` on macOS (Apple M4 Pro), the release gateway with one worker, admin enabled, and a one-route snapshot has ready idle RSS of 12,560 KB and a peak memory footprint of 4,948,448 bytes (`/usr/bin/time -l`). See `research/measurements/2026-12-15-baseline.md`.
- The release binary is 14.8 MB unstripped; its mapped text contributes to RSS as pages are touched.
- At `afd8e33` on Linux (`aarch64-unknown-linux-gnu`, glibc 2.36, `debian:bookworm-slim` container): proxy-only ready idle is RSS 7,760 kB / PSS 6,945 kB (anonymous 808 kB), which meets the target; with admin it is 8,716 kB. About 7 MB is file-backed binary text.
- After a 16 s HTTP/1.1 + h2c burst, peak RSS is 9,080 kB proxy-only and 10,688 kB with admin, but the one-second post-drain sample stays at the peak: anonymous memory grew from 808 kB to 2,000 kB and was not returned to the OS. The post-drain target fails.

## Open Questions

- Which retained anonymous memory is allocator caching (glibc arenas, `M_TRIM_THRESHOLD`) and which is still-live per-connection state (Hyper buffers, h2 state, `JoinSet` slots)?
- Which deployment architecture and libc should be the acceptance target?
- How much of the ~1 MB admin difference is Actix versus the SeaORM/sqlx pool?
- Does the allocator (system malloc vs a smaller allocator) change post-drain RSS?

## Next Useful Investigation

1. Compare post-drain RSS with `malloc_trim(0)` after connections drain, with `M_ARENA_MAX=1`, and with a different allocator, one change at a time on the same burst.
2. Count live allocations after drain (heap profiler or allocation counters) to separate retained state from allocator caching.
3. Repeat after each sub-project. Reproduction: build with `cargo build --release --target aarch64-unknown-linux-gnu` using a `zig cc -target aarch64-linux-gnu.2.36` wrapper as linker and C compiler (drop `-Wl,--fix-cortex-a53-843419`, which zig rejects), then run it in `debian:bookworm-slim` on the Compose network and read `/proc/1/status` and `/proc/1/smaps_rollup`.
