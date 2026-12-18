# syntax=docker/dockerfile:1

# Vanguard gateway image. One binary serves the proxy and the admin API; `migrate`
# applies the PostgreSQL migrations (Railway pre-deploy: `/usr/local/bin/migrate up`).
# See design.md, "Container Image".
#
# Build arguments:
#   OPT_LEVEL  release opt-level. 3 (default) favours throughput; "s" keeps memory lowest.
#              Trade-off measured in research/measurements/2026-12-15-memory.md.
#   AMD64_CPU  -C target-cpu for linux/amd64. Default x86-64-v3 (AVX2, BMI2, FMA, MOVBE):
#              the binary dies with SIGILL on a host without them. x86-64-v2 is portable.
#   ARM64_CPU  -C target-cpu for linux/arm64. Default neoverse-n1 (Armv8.2 with LSE
#              atomics: Graviton2+, Ampere Altra, Apple silicon). "generic" is portable.
# Each image is compiled on a host of its own architecture, so build scripts compiled
# with these flags run there too.

ARG RUST_VERSION=1.100
ARG DEBIAN=trixie
ARG DISTROLESS=debian13

FROM rust:${RUST_VERSION}-${DEBIAN} AS chef
ARG CARGO_CHEF_VERSION=0.1.78
RUN cargo install cargo-chef --locked --version ${CARGO_CHEF_VERSION}
WORKDIR /build

# The dependency recipe changes only when a manifest or the lockfile does.
FROM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path recipe.json

# Rust and C code (jemalloc, ring) are tuned for the same CPU.
FROM chef AS tuned-amd64
ARG AMD64_CPU=x86-64-v3
ENV RUSTFLAGS="-C target-cpu=${AMD64_CPU}" \
    CFLAGS="-march=${AMD64_CPU}"

FROM chef AS tuned-arm64
ARG ARM64_CPU=neoverse-n1
ENV RUSTFLAGS="-C target-cpu=${ARM64_CPU}" \
    CFLAGS="-mcpu=${ARM64_CPU}"

# The workspace release profile (fat LTO, one codegen unit) applies; these override
# only its opt-level and strip the symbol table.
FROM tuned-${TARGETARCH} AS builder
ARG OPT_LEVEL=3
ENV CARGO_PROFILE_RELEASE_OPT_LEVEL=${OPT_LEVEL} \
    CARGO_PROFILE_RELEASE_STRIP=symbols
COPY --from=planner /build/recipe.json recipe.json
RUN cargo chef cook --release --locked --recipe-path recipe.json \
        -p vanguard-proxy -p vanguard-postgres --bin vanguard-proxy --bin migrate
COPY . .
RUN cargo build --release --locked \
        -p vanguard-proxy -p vanguard-postgres --bin vanguard-proxy --bin migrate

# glibc, libgcc and CA certificates; no shell. Runs as uid 65532.
FROM gcr.io/distroless/cc-${DISTROLESS}:nonroot
COPY --from=builder /build/target/release/vanguard-proxy /build/target/release/migrate /usr/local/bin/
# The gateway defaults to loopback; a container must listen on every interface. "[::]"
# accepts IPv4 as well and suits Railway's IPv6 private network.
# It starts one proxy worker per CPU the container gets (at most 32). Without a CPU quota
# that is every host CPU: set VANGUARD_PROXY_WORKERS to override it; 1 keeps the
# single-core footprint and exact per-instance local rate limits.
ENV VANGUARD_PROXY_ADDR="[::]:8000" \
    VANGUARD_ADMIN_ADDR="[::]:8001" \
    PORTS="8000 internal cleartext"
EXPOSE 8000 8001 8443
CMD ["/usr/local/bin/vanguard-proxy"]
