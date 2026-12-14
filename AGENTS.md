# Vanguard Proxy Agent Instructions

Use the YAML below for every request. Follow applicable flows in order and read the relevant references. Paths are repository-relative. Explicit user instructions take precedence.

```yaml
policy:
  scope: Apply to Vanguard Proxy's Rust code, configuration, and verification.
  goal: Build a lightweight gateway for internal services that serves the Kong workflows used by midwess/hero with lower latency and memory use.
  must:
    - Use .dev/hero as the compatibility reference. If the local checkout is absent, consult https://github.com/midwess/hero. Trace the relevant Hero client and configuration before changing a gateway contract.
    - Keep the scope tied to actual internal use cases, including service and route registration and HTTP and gRPC forwarding. Check which Kong operations and fields Hero actually uses.
    - Preserve routing, protocol semantics, cancellation, and backpressure when optimizing.
    - Measure performance on release builds with representative features, settings, and traffic. Keep a simple baseline for each experiment.
  never:
    - Assume full Kong parity is required. Expand the compatibility surface only for a concrete consumer need or an explicit request.
    - Require build-host CPU features in a portable binary without detection and a supported fallback.
    - Claim a speedup or memory saving from source appearance, assembly length, or one sample.

flows:
  hard_problems:
    when: Starting related work or leaving a difficult problem unresolved.
    steps:
      - Check research/hard-problems/ for an existing note before repeating the investigation.
      - Record unresolved problems in research/hard-problems/<title>.md. Update an existing note rather than duplicating it. Include verified facts, open questions, evidence, source links, and the next useful investigation.
      - Remove the note when the problem meets its acceptance criteria. Keep lasting evidence in the relevant spec or acceptance record.
  hero_compatibility:
    when: Adding or changing behavior used by Hero's gateway clients.
    steps:
      - Trace the relevant flow from Hero's public API through its requests and response handling. Record which Hero revision defines the behavior being verified.
      - Identify the operations, fields, status codes, and protocol behavior the caller depends on. Check Kong's behavior when Hero leaves something implicit.
      - Verify through the normal entry point with the relevant Hero client or equivalent requests. Cover applicable failure paths, repeated registration, and streaming behavior.
    references:
      - .dev/hero/docs/features/api-gateway.md
      - .dev/hero/src/api_gateway/kong/client.rs
      - .dev/hero/docs/features/grpc-gateway.md
      - .dev/hero/src/grpc_gateway/channel.rs
  kong_plugin_reference:
    when: Implementing or changing a built-in Vanguard plugin.
    steps:
      - Before coding, review the matching Kong plugin's source, configuration schema, documentation, and tests at a recorded release or commit. If there is no direct counterpart, record the closest behavior and any gaps.
      - Trace the execution phases, ordering, defaults, and failure paths. Select the edge cases that apply to Vanguard and record intentional differences.
      - Adapt the applicable cases into Vanguard tests. Compare against the referenced Kong release where practical, including relevant HTTP and gRPC behavior.
      - Keep this workflow scoped to built-in plugins. Preserve Vanguard's streaming and memory requirements when adapting plugin behavior.
    references:
      - https://github.com/Kong/kong/tree/master/kong/plugins
      - https://github.com/Kong/kong/tree/master/spec/03-plugins
      - https://developer.konghq.com/gateway/entities/plugin/
  build_then_verify:
    when: Implementing a task or a group of related tasks from an approved proposal.
    steps:
      - Plan a small batch of checks before writing code. List the behavior each check proves and any relevant reference or configuration.
      - Compile and run focused tests while implementing. Run the planned batch after the related changes are in place, fix failures, and rerun it.
      - Run the relevant integration checks before marking the task complete. Record results and call out checks that were blocked.
  optimize:
    when: A change claims lower latency, memory use, binary size, or build time.
    steps:
      - Record the workload, baseline revision, rustc version, target, features, machine, and runtime settings.
      - Separate startup from steady state. Use representative HTTP or gRPC traffic, payload sizes, and concurrency. Include slow clients or upstreams when measuring buffering or streaming.
      - Change one suspected bottleneck and repeat the same workload. Report sample count, spread, and p50/p99 latency when the sample supports percentiles. Report throughput and steady-state or peak memory as relevant.
      - Compare with the previous Vanguard build for regressions. For comparisons with Kong, use equivalent routing, protocol settings, and workloads on the same host and record the Kong version.
      - Profile CPU with samply or cargo-flamegraph. Count allocations or syscalls separately when testing those costs. Use proportional set size when shared pages would distort a multi-process memory comparison and the platform supports it.
    references:
      - https://github.com/mstange/samply
      - https://github.com/flamegraph-rs/flamegraph
  inspect_codegen:
    when: Changing dispatch, layout, SIMD, or a hot loop for performance.
    steps:
      - Inspect the release caller with cargo-show-asm when the helper was inlined.
      - Use cargo-bloat on the release binary to identify large functions and crates. Measure stripped artifact bytes separately.
      - Compare clean build timings with identical features and cache conditions when addressing compilation cost.
      - Keep the simpler implementation when the measured benefit falls within run-to-run variation.
    references:
      - https://github.com/pacak/cargo-show-asm
      - https://github.com/RazrFalcon/cargo-bloat
      - https://matklad.github.io/2021/09/04/fast-rust-builds.html

conventions:
  database:
    must:
      - Use SeaORM or SeaQuery builders for all database queries and migrations. Never write raw SQL or use raw SQL execution or expression helpers.
      - Use application-generated ULIDs for surrogate IDs and the matching type for their foreign keys. Natural keys can stay as-is.
      - Coordinate writes across gateway instances in PostgreSQL. Use record locks when a read-modify-write needs them, and advance the shared configuration revision in the same transaction as the change.
  architecture:
    must:
      - Keep service and route configuration separate from request matching and upstream forwarding. Introduce abstractions when they take ownership of real behavior.
      - Keep configuration parsing and validation out of the request hot path where possible.
  naming:
    must:
      - Name types, modules, and fields after the gateway concepts or operations they represent. Preserve protocol and API names at external boundaries.
    never:
      - Use generic placeholders such as State, Inner, or Context when a more specific name is clear.
  layout:
    must:
      - Keep frequently scanned fields together. Measure size_of on the target and count live instances before shrinking a type.
      - Move rare diagnostics out of hot records. Box a large rare enum payload when reduced array footprint pays for allocation and indirection.
      - Consider typed u32 indices for dense, bounded collections. Check narrowing and validate that an index belongs to the collection at external boundaries.
      - Use append-only slots during an ID's lifetime or validate generations on reuse. A stale ID must never select a different entry.
      - Keep invariant-bearing fields private. Validate construction and every mutation that can invalidate the invariant.
      - Use documented niches such as Option<NonZeroU32> for optional IDs. Never use an observed Rust enum layout as a wire format.
    references:
      - https://nnethercote.github.io/perf-book/type-sizes.html
      - https://doc.rust-lang.org/std/option/#representation
      - https://docs.rs/cranelift-entity/latest/cranelift_entity/
      - https://rust-for-rustaceans.com/
  dispatch:
    must:
      - Convert generic convenience inputs once at the boundary. Put substantial shared work in a concrete function taking &[u8], &str, or &Path as appropriate.
      - Preserve input bytes where the protocol permits opaque bytes. Require UTF-8 only when the input contract requires text.
      - Stop generic parameters from propagating through layers that do not specialize on them.
      - Compare an enum for closed alternatives, a fn pointer for stateless callbacks, and a borrowed dyn Trait for runtime-selected behavior.
      - Keep static dispatch when specialization improves the measured hot loop. Measure code size and call cost together.
      - Prefer concrete futures for frequent calls. Use Pin<Box<dyn Future<Output = T>>> when runtime heterogeneity or recursion warrants the allocation.
      - Inspect enabled features and transitive dependencies before adding a dependency.
    references:
      - https://effective-rust.com/generics.html
      - https://raphlinus.github.io/rust/2019/08/21/rust-bloat.html
  hot_paths:
    must:
      - Use a plain or associated function taking individual fields when a helper needs only part of self. Keep disjoint borrows available to the caller.
      - Reuse scratch buffers where ownership allows. Bound retained capacity after oversized requests. Clearing a buffer does not erase its contents.
      - Coalesce small writes within a byte or latency budget. Preserve streaming and flush boundaries, propagate errors, and handle short writes.
      - Use slices, iterators, chunks_exact with explicit remainder handling, or a validated prefix to expose bounds to the optimizer.
      - Try branchless code only for a measured branch bottleneck. Compare predictable and mixed inputs and inspect generated code.
      - Move expensive rare error construction into a small #[cold] helper when profiling supports the split.
      - Benchmark byte searches on tiny inputs and long buffers, including misses. Reuse search state across inputs where possible.
      - For lookup bottlenecks, compare dense indexing with a hash table before proposing custom SIMD.
    references:
      - https://nnethercote.github.io/perf-book/bounds-checks.html
      - https://nnethercote.github.io/perf-book/heap-allocations.html
      - https://github.com/BurntSushi/memchr
      - https://github.com/rust-lang/hashbrown
  concurrency:
    must:
      - Use single-owner state on the local event loop and PostgreSQL transactions for shared persistent state. Do not use an application-level Mutex to coordinate work.
      - Reuse buffers and borrow values when practical. Keep allocation and retention bounded, especially on the proxy path.
      - Introduce lock-free coordination only after measuring contention and specifying ownership, progress, and reclamation.
      - Use Relaxed for independent counters. For publication, document the release operation and the acquire that observes it before reading the published data.
      - Keep blocking work off shared async executor threads. Bound queued bytes.
      - Batch cross-thread handoffs when profiling shows wakeup overhead. Check fairness and cancellation latency under load.
      - Borrow a slice for synchronous consumption. Use Bytes slices for shared owned payloads when copying dominates. Copy a small long-lived slice if it pins a large backing allocation.
      - Share immutable routing configuration where ownership permits. Keep mutable connection and stream state scoped to its owner.
    references:
      - https://marabos.nl/atomics/memory-ordering.html
      - https://ryhl.io/blog/async-what-is-blocking/
      - https://tokio.rs/blog/2019-10-scheduler
      - https://docs.rs/bytes/latest/bytes/struct.Bytes.html
  unsafe:
    must:
      - Isolate unavoidable unsafe operations behind a small safe abstraction. Review every safe method that can affect its invariants.
      - "Place a // SAFETY: explanation at each unsafe block or unsafe impl. Identify the source of each required guarantee, including lifetime, alignment, initialization, aliasing, or ownership as applicable."
      - Document caller obligations under a Safety heading for each public unsafe function.
      - Run focused pure-Rust tests under Miri where supported and verify platform-specific operations on their intended targets. Exercise concurrency protocols under varied interleavings.
    never:
      - Treat a passing Miri run as proof of soundness or as a benchmark.
      - Introduce unchecked indexing solely to silence a bounds check seen in a debug build.
    references:
      - https://doc.rust-lang.org/nomicon/safe-unsafe-meaning.html
      - https://github.com/rust-lang/miri

examples:
  compact_append_only_id: |
    use std::num::NonZeroU32;

    #[repr(transparent)]
    #[derive(Clone, Copy)]
    struct SlotId(NonZeroU32);

    impl SlotId {
        fn from_index(index: usize) -> Option<Self> {
            let raw = u32::try_from(index).ok()?.checked_add(1)?;
            Some(Self(NonZeroU32::new(raw)?))
        }

        fn index(self) -> usize {
            (self.0.get() - 1) as usize
        }
    }
    const _: () = assert!(size_of::<Option<SlotId>>() == 4);
  generic_boundary: |
    fn count_segments(path: impl AsRef<str>) -> usize {
        count_path_segments(path.as_ref())
    }

    fn count_path_segments(path: &str) -> usize {
        path.split('/').filter(|segment| !segment.is_empty()).count()
    }
  reuse_and_batch: |
    use std::io::{self, Write};

    // Caller validates the batch byte limit and owns the flush boundary.
    fn write_batch(out: &mut dyn Write, scratch: &mut Vec<u8>, parts: &[&[u8]])
        -> io::Result<()>
    {
        scratch.clear();
        for part in parts {
            scratch.extend_from_slice(part);
        }
        out.write_all(scratch)
    }

drills:
  compact_routes:
    steps:
      - Compare inline and boxed rare metadata in an array of route records.
      - Measure record size, allocation count, and peak memory. Verify identical results and exercise ID overflow and stale handles.
  dispatch_cost:
    steps:
      - Call a generic parser from three distinct input types. Compare with a thin adapter around one borrowed byte-slice core.
      - Consume the parsed result in each benchmark. Compare release throughput, generated callers, text size, and clean build time.
  streaming:
    steps:
      - Compare individual writes, a reused batch buffer, and shared Bytes slices with a bounded queue. Use both small chunks and large bursts.
      - Count write syscalls and bytes copied. Measure delivery latency and retained memory with a slow reader. Verify byte-for-byte delivery and disconnect handling.
  publication:
    steps:
      - Implement a single-producer handoff using a standard channel as the reference. Sketch an atomic version and identify what prevents premature reads and reuse.
      - Model the handoff interleavings before benchmarking. Exercise teardown and cancellation. Retain the channel unless the alternative has a defensible correctness argument and a measured benefit.
```
