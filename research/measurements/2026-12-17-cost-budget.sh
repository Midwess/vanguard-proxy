#!/bin/zsh
# proxy-workers-per-core tasks 2.1-2.3: runs 2026-12-17-cost-budget.py on Linux in a local
# container (Apple `container` here; any runtime with bind mounts works) and logs the host's
# load average beside it, since the container shares the host.
#
# Usage:
#   BINS=<dir> OUT=<dir> DB=postgres://user:pass@host:port [ROUNDS=3] [CPUS=12] [MEMORY=4G] \
#     [IMAGE=rust:1.100-bookworm] [BUILDS=base,new] zsh research/measurements/2026-12-17-cost-budget.sh PHASE...
# BINS holds base/, new/ and new-s/ with aarch64 Linux release builds (vanguard-proxy and
# migrate each; new/ also vanguard-loadgen and the SDK's approve example). DB must be
# reachable from the container and hold the databases the script names (cost_base,
# cost_new, cost_base_routes, cost_new_routes), each migrated by its build and empty.
# The image needs python3 and openssl (rust:1.100-bookworm has both; glibc 2.36).
#
# Cross-compiling the builds on macOS (zig 0.15, glibc 2.36):
#   CC_aarch64_unknown_linux_gnu=<zig cc -target aarch64-linux-gnu.2.36 wrapper> \
#   AR_aarch64_unknown_linux_gnu=<zig ar wrapper> AR=<zig ar wrapper> RANLIB=<zig ranlib wrapper> \
#   CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=<the cc wrapper> \
#   cargo build --release --target aarch64-unknown-linux-gnu -p vanguard-proxy ...
# AR and RANLIB matter: jemalloc's configure otherwise archives with the host's ar, and the
# link fails on missing _rjem_* symbols. The cc wrapper drops -Wl,--fix-cortex-a53-843419.
set -u
: ${BINS:?set BINS} ${OUT:?set OUT} ${DB:?set DB}
HERE=${0:A:h}
mkdir -p $OUT
( while true; do echo "$(date +%s) $(sysctl -n vm.loadavg)"; sleep 5; done ) >> $OUT/hostload.log &
LOAD=$!
trap "kill $LOAD" EXIT
container run --rm --cpus ${CPUS:-12} --memory ${MEMORY:-4G} \
  -v $BINS:/bins -v $OUT:/out -v $HERE:/scripts ${IMAGE:-rust:1.100-bookworm} \
  python3 -I /scripts/2026-12-17-cost-budget.py --bins /bins --db $DB --out /out \
  --rounds ${ROUNDS:-3} --builds ${BUILDS:-base,new} "$@"
