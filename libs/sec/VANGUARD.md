# SEC in Vanguard

This crate is Osant's SEC (`osant/crates/sec`), kept identical except for the deviations
below, until both projects share one SEC library. Update it by copying Osant's crate over
this one and reapplying these deviations; every deviation is marked `// Vanguard:` in the
source.

## Source

Osant `006ca54`, plus Osant's uncommitted `crates/sec` changes as of 2026-12-15:
- multithreaded executors (`Threaded`, `SharedComponents`);
- per-executor `OwnerSlots` with coordinated recall;
- per-object `Resource` admission;
- `TaskPlan`;
- `DispatchQueue::ready`.

Pin the next sync to an Osant commit once those changes are committed.

## Deviations

| Where | Deviation | Why |
|---|---|---|
| `src/orchestrator/system/function_system.rs` | `Flow { Continue, Stop }` as a handler output | A plugin or middleware handler that answered the request stops the rest of the phase. |
| `src/error.rs` | Hidden `Error::Stopped` | Carries `Flow::Stop` through the executor. |
| `src/orchestrator/schedule/executor.rs` | `finish` maps `Error::Stopped` to `Ok(())` | A stopped dispatch succeeded; callers never see `Stopped`. |
| `src/lib.rs`, `src/orchestrator/mod.rs`, `src/orchestrator/system/mod.rs` | Export `Flow` | |
| `src/orchestrator/state.rs` | Bundles of 9 to 12 components | Room for the request exchange to grow beyond its current eight components. |
| `src/orchestrator/system/function_system.rs` | Handlers with 10 and 11 parameters | The middleware chain's `Access` handler reads five exchange components and six worker resources. |
| `tests/flow.rs`, `tests/bundles.rs`, `tests/returned.rs`, `tests/arity.rs` | Tests for the above | |
| `Cargo.toml` | Explicit versions instead of Osant's workspace inheritance; this note | Vanguard's workspace does not share dependency versions. |

Moving `Flow`, the larger bundles and the wider handlers into Osant would remove every
deviation except `Cargo.toml`.
