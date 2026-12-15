# Pipeline Dispatch Overhead

## Problem

Introducing the SEC phase pipeline made locally answered requests about 15% (HTTP/1.1) to 18% (h2c) slower than the previous route-only build on the same host. Forwarded requests will pay the same per-request pipeline cost.

## Verified Facts

- `1d91485` vs `afd8e33`, release, Apple M4 Pro, one worker: HTTP/1.1 98.8k–105.1k vs 89.6k rps; h2c 204.7k–207.0k vs 170.1k rps. See `research/measurements/2026-12-15-pipeline-skeleton.md`.
- The workloads differ slightly: the new `503` has a JSON body and `content-type`.
- `sample` attributes about 78% of worker samples to `writev`/`recvfrom`. User time is spread across Hyper, SEC event matching and dispatch, handler closures, `HeaderMap` work, and allocation.
- Per request the pipeline now creates one six-component bundle (one `Rc` allocation), runs five SEC dispatches (`Route`, `Access`, `Balance`, `Response`, `Log`), clones an `Rc<RequestPipeline>`, and serializes a JSON message for local answers.

## Open Questions

- Which part dominates: the five dispatches, the component bundle, JSON local bodies, or the `HeaderMap` built for each local reply?
- How large is the overhead relative to a forwarded request once upstream I/O exists?

## Next Useful Investigation

Once forwarding exists (sub-project 2), profile the forwarding path with `samply` on Linux and compare: (1) the current pipeline, (2) skipping `Access`/`Response` dispatch when the route has no plugins, (3) pre-encoded static local bodies. Change one factor at a time with the same workload (task 3.9).
