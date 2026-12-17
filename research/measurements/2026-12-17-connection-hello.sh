#!/bin/zsh
# Runs 2026-12-17-connection-hello.py on Linux in a local container (Apple `container`
# here), as 2026-12-17-cost-budget.sh does, and logs the host's load average beside it.
#
# Usage:
#   BINS=<dir> OUT=<dir> DB=postgres://user:pass@host:port [ROUNDS=3] [CPUS=12] [MEMORY=4G] \
#     [IMAGE=rust:1.100-bookworm] [BUILDS=head,hello] [MARKER=bench-registered] zsh research/measurements/2026-12-17-connection-hello.sh PHASE...
# BINS holds head/ (1dfbe19) and hello/ with aarch64 Linux release builds: vanguard-proxy,
# migrate and the SDK's approve example each, and hello/vanguard-loadgen; presign/ (46a5c10)
# for BUILDS=presign,hello, with its own MARKER so its services are registered once. DB must be
# reachable from the container and hold empty databases hello_head and hello_hello; run the
# `migrate` phase first. Cross-compile as 2026-12-17-cost-budget.sh describes.
set -u
: ${BINS:?set BINS} ${OUT:?set OUT} ${DB:?set DB}
HERE=${0:A:h}
mkdir -p $OUT
( while true; do echo "$(date +%s) $(sysctl -n vm.loadavg)"; sleep 5; done ) >> $OUT/hostload.log &
LOAD=$!
trap "kill $LOAD" EXIT
container run --rm --cpus ${CPUS:-12} --memory ${MEMORY:-4G} \
  -v $BINS:/bins -v $OUT:/out -v $HERE:/scripts ${IMAGE:-rust:1.100-bookworm} \
  python3 -I /scripts/2026-12-17-connection-hello.py --bins /bins --db $DB --out /out \
  --rounds ${ROUNDS:-3} --builds ${BUILDS:-head,hello} --marker ${MARKER:-bench-registered} "$@"
