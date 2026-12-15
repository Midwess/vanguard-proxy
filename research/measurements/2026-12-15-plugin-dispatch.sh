#!/bin/zsh
# Task 3.9: dispatch overhead with all plugins registered, disabled vs enabled (release builds).
# Baseline 662bd53 (before cors/ip-restriction/rate-limiting/transformers) and HEAD run side by
# side on separate databases against one upstream; rounds rotate the order.
set -u
# Usage: BASE_BIN=<662bd53 vanguard-proxy> HEAD_BIN=<candidate vanguard-proxy> \
#        LOADGEN=<release vanguard-loadgen> OUT=<log dir> DB=postgres://user:pass@host:port \
#        zsh research/measurements/2026-12-15-plugin-dispatch.sh
# Both databases (vanguard_proxy_bench_base, vanguard_proxy_bench) must exist and be migrated.
S=${OUT:?set OUT to a directory for logs}
L=${LOADGEN:?set LOADGEN}
DB=${DB:?set DB}
export RUST_LOG=warn
$L serve --listen 127.0.0.1:19000 --body-bytes 256 > $S/upstream.log 2>&1 &
UP=$!
start() { # binary-path proxy-port admin-port database label
  DATABASE_URL=$DB/$4 VANGUARD_PROXY_ADDR=127.0.0.1:$2 VANGUARD_ADMIN_ADDR=127.0.0.1:$3 \
    /usr/bin/time -l $1 > $S/gw-$5.log 2> $S/gw-$5-time.txt &
}
start ${BASE_BIN:?set BASE_BIN} 18010 18011 vanguard_proxy_bench_base base
BASE_T=$!
start ${HEAD_BIN:?set HEAD_BIN} 18000 18001 vanguard_proxy_bench head
HEAD_T=$!
for port in 18001 18011; do
  for i in {1..50}; do curl -sf http://127.0.0.1:$port/healthz >/dev/null && break; sleep 0.1; done
done
BASE_P=$(pgrep -P $BASE_T)
HEAD_P=$(pgrep -P $HEAD_T)
register() { # admin-port service prefix scheme
  local A=http://127.0.0.1:$1
  curl -s -o /dev/null -X DELETE $A/services/$2
  local group=$(curl -sf -X PUT $A/services/$2 -H 'content-type: application/json' \
    -d "{\"routes\":[{\"name\":\"$2\",\"path_prefix\":\"$3\",\"replica_groups\":[{\"name\":\"g\"}]}]}" \
    | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["routes"][0]["replica_groups"][0]["id"])')
  curl -sf -X PUT $A/services/$2/replicas/01JBENCH000000000000000000 -H 'content-type: application/json' \
    -d "{\"detect_ip\":false,\"url\":\"$4://127.0.0.1:19000/\",\"group_ids\":[\"$group\"]}" > /dev/null || echo "replica failed for $2"
}
plugin() { # service json
  curl -sf -o /dev/null -X POST http://127.0.0.1:18001/services/$1/routes/$1/plugins \
    -H 'content-type: application/json' -d "$2" || echo "plugin failed for $1: $2"
}
for port in 18001 18011; do
  register $port plain /plain http
  register $port gplain /gplain grpc
done
for service in all gall; do
  register 18001 $service /$service $([ $service = all ] && echo http || echo grpc)
  plugin $service '{"name":"correlation-id","config":{"echo_downstream":true}}'
  plugin $service '{"name":"cors","config":{"origins":["https://app.example"]}}'
  plugin $service '{"name":"ip-restriction","config":{"allow":["127.0.0.1","::1"]}}'
  plugin $service '{"name":"request-size-limiting","config":{"allowed_payload_size":128}}'
  plugin $service '{"name":"rate-limiting","config":{"second":1000000000}}'
  plugin $service '{"name":"request-transformer","config":{"add":{"headers":["x-added:yes"]}}}'
  plugin $service '{"name":"response-transformer","config":{"add":{"headers":["x-added:yes"]}}}'
done
sleep 1.5
rss() { ps -o rss= -p $1 | tr -d ' '; }
echo "ready_rss_kb base=$(rss $BASE_P) head=$(rss $HEAD_P)"
for url in 18010/plain 18000/plain 18000/all 18010/nomatch 18000/nomatch; do
  curl -s -o /dev/null -w "smoke $url %{http_code}\n" -H 'origin: https://app.example' http://127.0.0.1:$url
done
curl -s -D - -o /dev/null -H 'origin: https://app.example' http://127.0.0.1:18000/all | tr -d '\r' | sed 's/^/  all: /'
ORIGIN=(--header 'origin: https://app.example')
run() { echo "== $1 $($L ${@:2} $ORIGIN --duration 5 --warmup 1 | head -3 | tr '\n' ' ' | sed -E 's/protocol=[^ ]+ connections=[0-9]+ streams=[0-9]+ duration_s=[0-9]+ //; s/latency_us //')"; }
h1() { run $1-h1 --url http://127.0.0.1:$2 --connections 32; }
h2() { run $1-h2c --url http://127.0.0.1:$2 --http2 --connections 4 --streams 8; }
case_base() { h1 base-disabled 18010/plain; h2 base-disabled 18010/gplain; h1 base-local404 18010/nomatch; }
case_off()  { h1 head-disabled 18000/plain; h2 head-disabled 18000/gplain; h1 head-local404 18000/nomatch; }
case_on()   { h1 head-enabled 18000/all; h2 head-enabled 18000/gall; }
for order in "base off on" "off on base" "on base off"; do
  echo "-- round: $order"
  for c in ${=order}; do case_$c; done
done
echo "post_rss_kb base=$(rss $BASE_P) head=$(rss $HEAD_P)"
kill -TERM $BASE_P $HEAD_P; wait $BASE_T $HEAD_T; kill $UP
for label in base head; do
  echo "$label: $(grep -E 'maximum resident set size|peak memory footprint' $S/gw-$label-time.txt | awk '{print $1, $NF}' | tr '\n' ' ')"
  echo "$label log lines: $(wc -l < $S/gw-$label.log)"
done
