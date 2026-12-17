#!/bin/zsh
# named-middleware tasks 10.1 and 10.2: the cost of each named middleware in a chain, and
# plain forwarding with the reserved-path guard (release builds, one gateway worker).
#
# Usage: GATEWAY=<release vanguard-proxy> LOADGEN=<release vanguard-loadgen> \
#        CALLBACK=<release vanguard-sdk example `approve` of the same revision> OUT=<dir> \
#        DATABASE_URL=<empty database migrated by the same revision> \
#        MODE=named|binding [ROUNDS=3] zsh research/measurements/2026-12-17-middleware-chain.sh
#
# With ROUNDS=1, alternate the builds round by round so background load on the host
# spreads over every build alike.
#
# MODE=named registers one consumer `bench` with routes /plain (chain off), /mw1, /mw2 and
# /mw4 (chains of 1, 2 and 4 named middleware) and one provider `bench-mw` providing m1-m4,
# all served by the `approve` example at /_vanguard/middleware/approve.
# MODE=binding is for the previous build: /plain on `bench`, and /mw1 on `bench-mw`, whose
# HMAC-signed binding calls the previous `approve` example at /.
set -u
G=${GATEWAY:?set GATEWAY}
L=${LOADGEN:?set LOADGEN}
CB=${CALLBACK:?set CALLBACK}
S=${OUT:?set OUT}
M=${MODE:?set MODE to named or binding}
ROUNDS=${ROUNDS:-3}
: ${DATABASE_URL:?set DATABASE_URL}
SECRET=$(printf '5e%.0s' {1..32})
export RUST_LOG=warn VANGUARD_PROXY_ADDR=127.0.0.1:18000 VANGUARD_ADMIN_ADDR=127.0.0.1:18001

$L serve --listen 127.0.0.1:19000 --body-bytes 256 > $S/upstream.log 2>&1 &
UP=$!
VANGUARD_SIGNING_SECRET=$SECRET VANGUARD_CALLBACK_ADDR=127.0.0.1:19100 $CB > $S/callback.log 2>&1 &
CBP=$!
/usr/bin/time -l $G > $S/gateway.log 2> $S/gateway-time.txt &
T=$!
for i in {1..50}; do curl -sf http://127.0.0.1:18001/healthz >/dev/null && break; sleep 0.1; done
P=$(pgrep -P $T vanguard-proxy)
A=http://127.0.0.1:18001
register() { # service replica url groups rules
  curl -sf -o /dev/null -X PUT $A/services/$1/replicas/$2 -H 'content-type: application/json' \
    -d "{\"version\":\"1.0.0\",\"rules\":$5,\"replica\":{\"detect_ip\":false,\"url\":\"$3\",\"groups\":$4}}" \
    || echo "registering $1 failed"
}
route() { # name chain
  if [[ $M == named ]]; then
    print -r -- "{\"name\":\"$1\",\"path_prefix\":\"/$1\",\"replica_groups\":[{\"name\":\"g\"}],\"middleware\":$2}"
  else
    print -r -- "{\"name\":\"$1\",\"path_prefix\":\"/$1\",\"replica_groups\":[{\"name\":\"g\"}]}"
  fi
}
if [[ $M == named ]]; then
  provided=""
  for m in m1 m2 m3 m4; do
    provided+="{\"name\":\"$m\",\"path\":\"/_vanguard/middleware/approve\",\"forward_headers\":[\"authorization\"],\"replica_groups\":[{\"name\":\"default\"}]},"
  done
  register bench-mw approve http://127.0.0.1:19100/ '["default"]' "{\"provided_middleware\":[${provided%,}]}"
  routes="$(route plain '[]'),$(route mw1 '["m1"]'),$(route mw2 '["m1","m2"]'),$(route mw4 '["m1","m2","m3","m4"]')"
  register bench upstream http://127.0.0.1:19000/ '["g"]' "{\"routes\":[$routes]}"
  ROUTES=(plain mw1 mw2 mw4)
else
  register bench upstream http://127.0.0.1:19000/ '["g"]' "{\"routes\":[$(route plain)]}"
  register bench-mw upstream http://127.0.0.1:19000/ '["g"]' "{\"routes\":[$(route mw1)]}"
  curl -sf -o /dev/null -X PUT $A/services/bench-mw/middleware -H 'content-type: application/json' \
    -d "{\"callback_url\":\"http://127.0.0.1:19100/\",\"forward_headers\":[\"authorization\"],\"signing_secret\":\"$SECRET\"}" \
    || echo "binding failed"
  ROUTES=(plain mw1)
fi
sleep 1.5
AUTH=(--header 'authorization: Bearer bench')
for r in $ROUTES; do
  curl -s -o /dev/null -w "smoke /$r %{http_code}\n" -H 'authorization: Bearer bench' http://127.0.0.1:18000/$r
done
run() { echo "== $1 $($L ${@:2} $AUTH --duration 5 --warmup 1 | head -3 | tr '\n' ' ' | sed -E 's/protocol=[^ ]+ connections=[0-9]+ streams=[0-9]+ duration_s=[0-9]+ //; s/latency_us //')"; }
for round in {1..$ROUNDS}; do
  echo "-- round $round load $(sysctl -n vm.loadavg)"
  for c in 1 32; do
    for r in $ROUTES; do
      run $r-c$c --url http://127.0.0.1:18000/$r --connections $c
    done
  done
done
echo "gateway_rss_kb $(ps -o rss= -p $P | tr -d ' ')"
kill -TERM $P; wait $T 2>/dev/null; kill $UP $CBP
grep -E 'maximum resident set size|peak memory footprint' $S/gateway-time.txt
