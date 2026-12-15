# Idle Memory on the Deployment Target

## Problem

design.md requires ready idle RSS ≤ 8 MB, peak ≤ 50 MB, and ≤ 8 MB one second after a burst drains. The only measurements so far are on macOS, where RSS counts shared system-library pages.

## Verified Facts

- At revision `2206f62` on macOS (Apple M4 Pro), the release gateway with one worker, admin enabled, and a one-route snapshot has ready idle RSS of 12,560 KB and a peak memory footprint of 4,948,448 bytes (`/usr/bin/time -l`). See `research/measurements/2026-12-15-baseline.md`.
- The release binary is 14.8 MB unstripped; its mapped text contributes to RSS as pages are touched.

## Open Questions

- What is idle RSS and proportional set size on the Linux deployment target with the same configuration?
- How much of idle RSS is the admin listener and SeaORM/sqlx pools (two pool connections) versus Hyper workers?
- Does the allocator (system malloc vs a smaller allocator) change post-drain RSS?

## Next Useful Investigation

Build for `aarch64-unknown-linux-gnu` (or the deployment architecture), run it in a Linux container next to the Compose PostgreSQL, and record `VmRSS`, `Pss` (from `/proc/<pid>/smaps_rollup`), and `VmHWM` for: proxy only (`VANGUARD_ADMIN_ENABLED=false`), proxy plus admin, and after a burst. Repeat after each sub-project of `implement-proxy-end-to-end`.
