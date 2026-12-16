# Gateway Signing CPU Cost

## Problem

Since `gateway-signing`, every forwarded request and every middleware callback carries an ed25519 signature. On Linux aarch64 this nearly doubles the gateway CPU per forwarded request and halves what one worker can forward, more than the macOS measurement in `research/measurements/2026-12-17-gateway-signing.md` suggested (a fifth of saturated throughput).

## Verified Facts

`research/measurements/2026-12-17-cost-budget.md`, release builds, one worker, aarch64 Linux in a local container, 32 connections (h2c: 4 × 8 streams), 5 s measured, three rounds; medians, gateway CPU time per answered request:

| Path | `aaa0411` | `gateway-0.2.0` (ring `opt-level` 3) | Difference |
|---|---|---|---|
| Plain HTTP/1.1 forward | 9.87 µs, 101k rps | 18.45 µs, 54k rps | +8.6 µs |
| h2c gRPC forward | 11.61 µs, 86k rps | 20.04 µs, 50k rps | +8.4 µs |
| HTTPS listener forward | 10.12 µs, 99k rps | 18.98 µs, 53k rps | +8.9 µs |
| Seven plugins | 11.12 µs, 90k rps | 20.00 µs, 50k rps | +8.9 µs |
| Local `404` (nothing signed) | 4.01 µs | 4.20 µs | within spread |

- The increase is the same on every forwarding path and absent on the local `404`, so it follows the signature, not routing or the listener.
- Each named middleware adds about 16.5 µs of gateway CPU (chains of 1, 2 and 4: 35.3, 52.5 and 84.4 µs per request), one signed callback plus its exchange.
- With `ring` at `opt-level = "s"` the plain forward costs 20.75 µs and a chain of four 99.5 µs: the `opt-level` 3 override (`Cargo.toml`) saves 2.3 µs per signature.
- The micro benchmark measured 7.6–8.0 µs per signature at `opt-level` 3 on macOS; the end-to-end difference here, 8.4–8.9 µs, leaves well under 1 µs for everything else signing adds (header formatting, one allocation, the ingress strip).
- The approved 0.2.0 design signs every hop with ed25519 so apps verify with the public key alone (`design.md`, "Gateway Signing"); this note does not reopen that choice, only its cost.

## Open Questions

- How fast are other ed25519 signers on aarch64 Linux and x86_64 (aws-lc-rs, ed25519-dalek), and what do they add to the binary and to resident memory? `aws-lc-rs` was set aside for size in `design.md` ("HTTPS and Certificates").
- Is any of the 8.5 µs outside the signature itself on Linux? macOS `sample` attributed the gateway's hot frames to `ring`'s field arithmetic (`fe_mul_impl`, `fe_loose_invert`); no Linux profile was taken (`perf` and `samply` are not available in the measurement container).

## Next Useful Investigation

Benchmark signing one representative signed text (`v=1;…`, 200–300 bytes) with `ring` 0.17 at `opt-level` 3, `aws-lc-rs` and `ed25519-dalek` on aarch64 Linux and x86_64 (release, 7 samples of 20,000 signatures each), and measure each one's stripped binary size and idle RSS in the gateway. Change the signer only if a candidate saves several microseconds per signature for an acceptable size and memory cost, then rerun `2026-12-17-cost-budget.sh paths` against this build.
