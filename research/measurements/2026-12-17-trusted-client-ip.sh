#!/bin/zsh
# trusted-client-ip tasks 6.1 and 6.2: forwarding through one gateway worker with the
# client IP resolved at ingress, against the previous build (release builds).
#
# Usage: BASE=<previous release vanguard-proxy> NEW=<this change's release vanguard-proxy> \
#        LOADGEN=<release vanguard-loadgen> OUT=<dir> \
#        DATABASE_URL=<empty database migrated by either revision> \
#        [ROUNDS=3] [MODE=full|ab] zsh research/measurements/2026-12-17-trusted-client-ip.sh
#
# MODE=ab runs only the 1-connection HTTP/1.1 workload for base-none, empty-none, base-one
# and one, alternating builds case by case (use ROUNDS=6), for a tighter latency comparison
# on a busy host.
#
# Each round runs every case once, in this order, so background load on the host spreads
# over all of them alike. Every header case runs on both builds with the same traffic, so
# the pair differs only in the walk (the previous build forwards the header unread):
#   base-none   previous build, no X-Forwarded-For
#   empty-none  this change, VANGUARD_TRUSTED_IPS unset, no X-Forwarded-For
#   base-one    previous build, X-Forwarded-For: 203.0.113.7
#   one         this change, peer trusted, the same header (one element walked)
#   base-two    previous build, X-Forwarded-For: 203.0.113.7, 127.0.0.2
#   two         this change, peer trusted, the same header (two elements walked)
#   base-worst  previous build, a long prefix and 20 trusted elements
#   worst       this change, peer trusted, the same header (the walk stops at its
#               16-element bound); 30 KiB prefix over HTTP/1.1, 14 KiB over h2c, whose
#               header list is capped at 16 KiB
# The trusted cases use VANGUARD_TRUSTED_IPS=127.0.0.1,127.0.0.2 so that `two` walks two
# elements. Workloads: HTTP/1.1 with 1 and 32 connections to /fwd (HTTP/1.1 replica), h2c
# with 4 connections x 8 streams to /grpc (h2c replica); 1 s warmup, 5 s measured.
set -u
B=${BASE:?set BASE}
N=${NEW:?set NEW}
L=${LOADGEN:?set LOADGEN}
S=${OUT:?set OUT}
ROUNDS=${ROUNDS:-3}
: ${DATABASE_URL:?set DATABASE_URL}
export RUST_LOG=warn VANGUARD_PROXY_ADDR=127.0.0.1:18000 VANGUARD_ADMIN_ADDR=127.0.0.1:18001
A=http://127.0.0.1:18001
TRUSTED=127.0.0.1,127.0.0.2
ELEMENTS=$(printf ', 127.0.0.2%.0s' {1..20})
WORST_H1="$(printf '7%.0s' {1..30720})$ELEMENTS"
WORST_H2="$(printf '7%.0s' {1..14336})$ELEMENTS"

$L serve --listen 127.0.0.1:19000 --body-bytes 256 > $S/upstream.log 2>&1 &
UP=$!

register() { # service url route
  curl -sf -o /dev/null -X PUT $A/services/$1/replicas/$1-r -H 'content-type: application/json' \
    -d "{\"version\":\"1.0.0\",\"rules\":{\"routes\":[{\"name\":\"$3\",\"path_prefix\":\"/$3\",\"replica_groups\":[{\"name\":\"g\"}]}]},\"replica\":{\"detect_ip\":false,\"url\":\"$2\",\"groups\":[\"g\"]}}" \
    || echo "registering $1 failed"
}

# case binary trusted h1-header h2-header
measure() {
  local name=$1 gateway=$2 trusted=$3 h1=$4 h2=$5
  if [[ -n $trusted ]]; then export VANGUARD_TRUSTED_IPS=$trusted; else unset VANGUARD_TRUSTED_IPS; fi
  /usr/bin/time -l $gateway > $S/gateway-$name.log 2> $S/time-$name-$round.txt &
  local t=$!
  for i in {1..100}; do curl -sf $A/healthz >/dev/null && break; sleep 0.1; done
  local p=$(pgrep -P $t vanguard-proxy)
  register bench http://127.0.0.1:19000/ fwd
  register bench-grpc grpc://127.0.0.1:19000/ grpc
  sleep 1.5
  local h1args=() h2args=()
  [[ -n $h1 ]] && h1args=(--header "x-forwarded-for: $h1")
  [[ -n $h2 ]] && h2args=(--header "x-forwarded-for: $h2")
  echo "smoke $name h1 $(curl -s -o /dev/null -w '%{http_code}' ${h1args/--header/-H} http://127.0.0.1:18000/fwd)"
  local counts=(1 32)
  [[ $MODE == ab ]] && counts=(1)
  for c in $counts; do
    echo "== $name h1-c$c $($L --url http://127.0.0.1:18000/fwd --connections $c $h1args --duration 5 --warmup 1 2>&1 | head -3 | tr '\n' ' ')"
  done
  [[ $MODE == ab ]] || echo "== $name h2c-4x8 $($L --url http://127.0.0.1:18000/grpc --http2 --connections 4 --streams 8 $h2args --duration 5 --warmup 1 2>&1 | head -3 | tr '\n' ' ')"
  echo "rss_kb $name $(ps -o rss= -p $p | tr -d ' ')"
  kill -TERM $p; wait $t 2>/dev/null
  grep -E 'maximum resident set size|peak memory footprint' $S/time-$name-$round.txt | tr -s ' ' | sed "s/^/$name /"
}

MODE=${MODE:-full}
for round in {1..$ROUNDS}; do
  echo "-- round $round load $(sysctl -n vm.loadavg)"
  measure base-none $B "" "" ""
  measure empty-none $N "" "" ""
  measure base-one $B "" "203.0.113.7" "203.0.113.7"
  measure one $N $TRUSTED "203.0.113.7" "203.0.113.7"
  [[ $MODE == ab ]] && continue
  measure base-two $B "" "203.0.113.7, 127.0.0.2" "203.0.113.7, 127.0.0.2"
  measure two $N $TRUSTED "203.0.113.7, 127.0.0.2" "203.0.113.7, 127.0.0.2"
  measure base-worst $B "" "$WORST_H1" "$WORST_H2"
  measure worst $N $TRUSTED "$WORST_H1" "$WORST_H2"
done
kill $UP
