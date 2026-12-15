# Pipeline Dispatch Overhead

## Problem

Introducing the SEC phase pipeline made locally answered requests about 15% (HTTP/1.1) to 18% (h2c) slower than the previous route-only build on the same host. Forwarded requests will pay the same per-request pipeline cost.

## Verified Facts

- `1d91485` vs `afd8e33`, release, Apple M4 Pro, one worker: HTTP/1.1 98.8k–105.1k vs 89.6k rps; h2c 204.7k–207.0k vs 170.1k rps. See `research/measurements/2026-12-15-pipeline-skeleton.md`.
- The workloads differ slightly: the new `503` has a JSON body and `content-type`.
- `sample` attributes about 78% of worker samples to `writev`/`recvfrom`. User time is spread across Hyper, SEC event matching and dispatch, handler closures, `HeaderMap` work, and allocation.
- Per request the pipeline now creates one six-component bundle (one `Rc` allocation), runs five SEC dispatches (`Route`, `Access`, `Balance`, `Response`, `Log`), clones an `Rc<RequestPipeline>`, and serializes a JSON message for local answers.
- Task 3.9 (`research/measurements/2026-12-15-plugin-dispatch.md`, `662bd53` vs `01fc8ca`, release, one worker):
  - Registering all seven plugin handlers on routes that enable none costs about 0.4 µs per forwarded HTTP/1.1 request (+1.7%) and 0.26 µs per h2c request (+1.9%). The round ranges overlap.
  - Local `404`s are unchanged (93.3k vs 93.1k rps).
  - Enabling all seven costs another 1.3 µs per request on HTTP/1.1 and 2.4 µs on h2c. On h2c, most of it is HPACK encoding of response headers whose values change per request, plus `HeaderMap` growth.
- The same profiles show h2's `tracing` spans calling into the `log` facade on every request: `Span::log`, `Span::record_all`, and `env_logger::Logger::enabled`, about 140 samples per 4 s, the same order as the whole plugin cost. `actix-codec` (admin) enables `tracing/log`, and feature unification applies it to h2 in the same binary, even though `RUST_LOG=warn` drops the records.

## Open Questions

- Which part dominates: the five dispatches, the component bundle, JSON local bodies, or the `HeaderMap` built for each local reply?
- How much does the `tracing` → `log` bridge cost each h2 request? `1d91485` already linked the admin (and `actix-codec`), so the bridge does not explain the 1.13 regression, but every h2c request pays for it.
- Is the 2% registered-but-disabled cost worth skipping `Access`/`Response` dispatch for routes without plugins, given that it sits close to run-to-run variation?

## Next Useful Investigation

1. Stop the `tracing` → `log` bridge, for example by installing a global no-op `tracing` subscriber at startup so h2 spans are disabled at their callsites, or by keeping `tracing/log` out of the gateway binary. Rerun the 3.9 h2c workloads against `01fc8ca`. Logging setup belongs to the observability tasks (4.x).
2. Then profile again with `samply` on Linux. Compare skipping `Access`/`Response` dispatch for routes without plugins and pre-encoded static local bodies, changing one factor at a time.
