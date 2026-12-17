#!/bin/zsh
# gateway-signing tasks 7.3 and 7.4: what signing every hop costs end to end (release
# builds, one gateway worker), against the previous build, and what verifying costs an app.
#
# MODE=chain (7.3). Usage:
#   BUILDS="base:<gateway>:<approve example> s:<gateway>:<approve example> o3:<gateway>:<approve example>" \
#   LOADGEN=<release vanguard-loadgen> OUT=<dir> DATABASE_URL=<database migrated by this change> \
#   MODE=chain [ROUNDS=3] zsh research/measurements/2026-12-17-gateway-signing.sh
# A build named `base` is the previous build (trusted-client-ip): its `approve` example only
# serves callbacks, so the provider is registered here. Other builds are this change, whose
# `approve` example registers its provider itself and verifies every callback. Each round
# runs every build once, in the order given, so background load spreads over all of them.
# Consumer `bench` has /plain (chain off), /mw1, /mw2 and /mw4 (chains of 1, 2 and 4 of the
# names m1-m4, provided by `bench-mw`), all to one `vanguard-loadgen serve` replica
# (256-byte body). 1 and 32 connections, 1 s warmup, 5 s measured. Both services are
# deleted after each run, so every build registers its own provider rules.
#
# MODE=app (7.4). Usage:
#   GATEWAY=<this change's gateway> UPSTREAM=<the scratch `upstream` app> LOADGEN=... OUT=... \
#   DATABASE_URL=... APPS="plain layer cache:<capacity>" MODE=app [ROUNDS=3] zsh ...
# The app answers /fwd itself (256 bytes) without verifying, behind the verifier's layer,
# or with the replay cache as well; each mode runs once per round.
set -u
L=${LOADGEN:?set LOADGEN}
S=${OUT:?set OUT}
ROUNDS=${ROUNDS:-3}
MODE=${MODE:?set MODE to chain or app}
: ${DATABASE_URL:?set DATABASE_URL}
export RUST_LOG=warn VANGUARD_PROXY_ADDR=127.0.0.1:18000 VANGUARD_ADMIN_ADDR=127.0.0.1:18001
A=http://127.0.0.1:18001

$L serve --listen 127.0.0.1:19000 --body-bytes 256 > $S/upstream.log 2>&1 &
UP=$!

register() { # service replica url groups rules
  curl -sf -o /dev/null -X PUT $A/services/$1/replicas/$2 -H 'content-type: application/json' \
    -d "{\"version\":\"1.0.0\",\"rules\":$5,\"replica\":{\"detect_ip\":false,\"url\":\"$3\",\"groups\":$4}}" \
    || echo "registering $1 failed"
}
route() { # name chain
  print -r -- "{\"name\":\"$1\",\"path_prefix\":\"/$1\",\"replica_groups\":[{\"name\":\"g\"}],\"middleware\":$2}"
}
start_gateway() { # name binary
  /usr/bin/time -l $2 > $S/gateway-$1-$round.log 2> $S/time-$1-$round.txt &
  T=$!
  for i in {1..100}; do curl -sf $A/healthz >/dev/null && break; sleep 0.1; done
  P=$(pgrep -P $T vanguard-proxy)
}
stop_gateway() { # name
  echo "gateway_rss_kb $1 $(ps -o rss= -p $P | tr -d ' ')"
  kill -TERM $P; wait $T 2>/dev/null
  grep -E 'maximum resident set size|peak memory footprint' $S/time-$1-$round.txt | tr -s ' ' | sed "s/^/$1 /"
}
run() { echo "== $1 $($L ${@:2} --header 'authorization: Bearer bench' --duration 5 --warmup 1 | head -3 | tr '\n' ' ' | sed -E 's/protocol=[^ ]+ connections=[0-9]+ streams=[0-9]+ duration_s=[0-9]+ //; s/latency_us //')"; }

chain() { # name gateway approve
  local name=$1
  start_gateway $name $2
  local provided=""
  if [[ $name == base ]]; then
    for m in m1 m2 m3 m4; do
      provided+="{\"name\":\"$m\",\"path\":\"/_vanguard/middleware/approve\",\"forward_headers\":[\"authorization\"],\"replica_groups\":[{\"name\":\"default\"}]},"
    done
    VANGUARD_CALLBACK_ADDR=127.0.0.1:19100 $3 > $S/callback-$name-$round.log 2>&1 &
    CBP=$!
    sleep 0.5
    register bench-mw approve http://127.0.0.1:19100/ '["default"]' "{\"provided_middleware\":[${provided%,}]}"
  else
    VANGUARD_ADMIN_URL=$A VANGUARD_CALLBACK_ADDR=127.0.0.1:19100 VANGUARD_SERVICE=bench-mw \
      VANGUARD_REPLICA_ID=approve VANGUARD_PROVIDED=m1,m2,m3,m4 $3 > $S/callback-$name-$round.log 2>&1 &
    CBP=$!
    for i in {1..50}; do curl -sf $A/services/bench-mw >/dev/null && break; sleep 0.1; done
  fi
  local routes="$(route plain '[]'),$(route mw1 '["m1"]'),$(route mw2 '["m1","m2"]'),$(route mw4 '["m1","m2","m3","m4"]')"
  register bench upstream http://127.0.0.1:19000/ '["g"]' "{\"routes\":[$routes]}"
  sleep 1.5
  for r in plain mw1 mw2 mw4; do
    echo "smoke $name /$r $(curl -s -o /dev/null -w '%{http_code}' -H 'authorization: Bearer bench' http://127.0.0.1:18000/$r)"
  done
  for c in 1 32; do
    for r in plain mw1 mw2 mw4; do
      run $name-$r-c$c --url http://127.0.0.1:18000/$r --connections $c
    done
  done
  for service in bench bench-mw; do curl -sf -o /dev/null -X DELETE $A/services/$service; done
  stop_gateway $name
  kill $CBP; wait $CBP 2>/dev/null
}

app() { # mode
  local name=app-${1%%:*}
  start_gateway $name $GATEWAY
  UPSTREAM_ADDR=127.0.0.1:19200 VANGUARD_ADMIN_URL=$A MODE=$1 /usr/bin/time -l $UPSTREAM \
    > $S/app-$name-$round.log 2> $S/app-time-$name-$round.txt &
  local at=$!
  for i in {1..50}; do curl -sf $A/services/bench-up >/dev/null && break; sleep 0.1; done
  local ap=$(pgrep -P $at upstream)
  sleep 1.5
  echo "smoke $name $(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:18000/fwd) direct $(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:19200/fwd)"
  for c in 1 32; do
    run $name-c$c --url http://127.0.0.1:18000/fwd --connections $c
  done
  echo "app_rss_kb $name $(ps -o rss= -p $ap | tr -d ' ')"
  kill -TERM $ap; wait $at 2>/dev/null
  grep -E 'maximum resident set size|peak memory footprint' $S/app-time-$name-$round.txt | tr -s ' ' | sed "s/^/app $name /"
  curl -sf -o /dev/null -X DELETE $A/services/bench-up
  stop_gateway $name
}

for round in {1..$ROUNDS}; do
  echo "-- round $round load $(sysctl -n vm.loadavg)"
  if [[ $MODE == chain ]]; then
    for build in ${=BUILDS:?set BUILDS}; do
      parts=(${(s.:.)build})
      chain $parts[1] $parts[2] $parts[3]
    done
  else
    for mode in ${=APPS:?set APPS}; do
      app $mode
    done
  fi
done
kill $UP
