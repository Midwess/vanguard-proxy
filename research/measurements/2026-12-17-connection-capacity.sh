#!/bin/zsh
# Runs 2026-12-17-connection-capacity.py on Linux in a local container (Apple `container`
# here), as 2026-12-17-cost-budget.sh does, and logs the host's load average beside it.
#
# Usage:
#   BINS=<dir> OUT=<dir> DB=postgres://user:pass@host:port/db BUILDS=a,b [ROUNDS=3] [CPUS=12] \
#     [MEMORY=4G] [IMAGE=rust:1.100-bookworm] zsh research/measurements/2026-12-17-connection-capacity.sh PHASE...
# BINS holds one directory per build with aarch64 Linux release builds of vanguard-proxy and
# migrate; the first build also holds vanguard-loadgen. DB is one empty database reachable
# from the container; run the `migrate` and `register` phases first. Cross-compile as
# 2026-12-17-cost-budget.sh describes.
set -u
: ${BINS:?set BINS} ${OUT:?set OUT} ${DB:?set DB} ${BUILDS:?set BUILDS}
HERE=${0:A:h}
mkdir -p $OUT
( while true; do echo "$(date +%s) $(sysctl -n vm.loadavg)"; sleep 5; done ) >> $OUT/hostload.log &
LOAD=$!
trap "kill $LOAD" EXIT
container run --rm --cpus ${CPUS:-12} --memory ${MEMORY:-4G} \
  -v $BINS:/bins -v $OUT:/out -v $HERE:/scripts ${IMAGE:-rust:1.100-bookworm} \
  python3 -I /scripts/2026-12-17-connection-capacity.py --bins /bins --db $DB --out /out \
  --rounds ${ROUNDS:-3} --builds $BUILDS "$@"
