#!/bin/zsh
# Task 6.11: middleware callback round trip (release builds, one gateway worker).
# Usage: GATEWAY=<release vanguard-proxy> LOADGEN=<release vanguard-loadgen> \
#        CALLBACK=<release vanguard-sdk example `approve`> OUT=<dir> \
#        DATABASE_URL=<migrated bench database with the /plain route> \
#        zsh research/measurements/2026-12-15-middleware.sh
set -u
G=${GATEWAY:?set GATEWAY}
L=${LOADGEN:?set LOADGEN}
CB=${CALLBACK:?set CALLBACK}
S=${OUT:?set OUT}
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
curl -s -o /dev/null -X DELETE $A/services/mw
GROUP=$(curl -sf -X PUT $A/services/mw -H 'content-type: application/json' \
  -d '{"routes":[{"name":"mw","path_prefix":"/mw","replica_groups":[{"name":"g"}]}]}' \
  | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["routes"][0]["replica_groups"][0]["id"])')
curl -sf -o /dev/null -X PUT $A/services/mw/replicas/01JBENCHMW0000000000000000 -H 'content-type: application/json' \
  -d "{\"detect_ip\":false,\"url\":\"http://127.0.0.1:19000/\",\"group_ids\":[\"$GROUP\"]}" || echo "replica failed"
curl -sf -o /dev/null -X PUT $A/services/mw/middleware -H 'content-type: application/json' \
  -d "{\"callback_url\":\"http://127.0.0.1:19100/\",\"forward_headers\":[\"authorization\"],\"signing_secret\":\"$SECRET\"}" || echo "binding failed"
sleep 1.5
AUTH=(--header 'authorization: Bearer bench')
for route in plain mw; do
  curl -s -o /dev/null -w "smoke /$route %{http_code}\n" -H 'authorization: Bearer bench' http://127.0.0.1:18000/$route
done
run() { echo "== $1 $($L ${@:2} $AUTH --duration 5 --warmup 1 | head -3 | tr '\n' ' ' | sed -E 's/protocol=[^ ]+ connections=[0-9]+ streams=[0-9]+ duration_s=[0-9]+ //; s/latency_us //')"; }
for round in 1 2 3; do
  echo "-- round $round"
  run plain-c1  --url http://127.0.0.1:18000/plain --connections 1
  run mw-c1     --url http://127.0.0.1:18000/mw --connections 1
  run plain-c32 --url http://127.0.0.1:18000/plain --connections 32
  run mw-c32    --url http://127.0.0.1:18000/mw --connections 32
done
echo "gateway_rss_kb $(ps -o rss= -p $P | tr -d ' ')"
kill -TERM $P; wait $T 2>/dev/null; kill $UP $CBP
grep -E 'maximum resident set size|peak memory footprint' $S/gateway-time.txt
