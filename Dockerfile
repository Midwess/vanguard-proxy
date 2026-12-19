# syntax=docker/dockerfile:1

# Build on the target architecture with the Rust toolchain's portable CPU defaults.

ARG RUST_VERSION=1.100

FROM rust:${RUST_VERSION}-alpine AS chef
ARG CARGO_CHEF_VERSION=0.1.78
RUN apk add --no-cache build-base
RUN cargo install cargo-chef --locked --version ${CARGO_CHEF_VERSION}
WORKDIR /build

# The dependency recipe changes only when a manifest or the lockfile does.
FROM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path recipe.json

# The workspace release profile (fat LTO, one codegen unit) applies; these override
# only its opt-level and strip the symbol table.
FROM chef AS builder
ARG OPT_LEVEL=3
ENV CARGO_PROFILE_RELEASE_OPT_LEVEL=${OPT_LEVEL} \
    CARGO_PROFILE_RELEASE_STRIP=symbols
COPY --from=planner /build/recipe.json recipe.json
RUN cargo chef cook --release --locked --recipe-path recipe.json \
        --target "$(rustc --print host-tuple)" -p vanguard-proxy --bin vanguard-proxy
COPY . .
RUN set -eu; \
    target="$(rustc --print host-tuple)"; \
    case "$target" in x86_64-unknown-linux-musl|aarch64-unknown-linux-musl) ;; *) exit 1 ;; esac; \
    cargo build --release --locked --target "$target" -p vanguard-proxy --bin vanguard-proxy; \
    cp "target/$target/release/vanguard-proxy" /vanguard-proxy; \
    program_headers="$(readelf -lW /vanguard-proxy)"; \
    dynamic_section="$(readelf -dW /vanguard-proxy)"; \
    if printf '%s\n%s\n' "$program_headers" "$dynamic_section" | grep -Eq 'INTERP|NEEDED'; then \
        echo "vanguard-proxy requires a shared library or an ELF interpreter" >&2; \
        exit 1; \
    fi

FROM scratch
COPY --from=builder /vanguard-proxy /usr/local/bin/vanguard-proxy
USER 65532:65532
# The gateway defaults to loopback; a container must listen on every interface. "[::]"
# accepts IPv4 as well and suits Railway's IPv6 private network.
# It starts one proxy worker per CPU the container gets (at most 32). Without a CPU quota
# that is every host CPU: set VANGUARD_PROXY_WORKERS to override it; 1 keeps the
# single-core footprint and exact per-instance local rate limits.
ENV VANGUARD_PROXY_ADDR="[::]:8000" \
    VANGUARD_ADMIN_ADDR="[::]:8001" \
    PORTS="8000 internal cleartext"
EXPOSE 8000 8001 8443
ENTRYPOINT ["/usr/local/bin/vanguard-proxy"]
