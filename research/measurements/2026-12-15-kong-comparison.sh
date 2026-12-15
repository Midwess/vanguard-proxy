#!/bin/bash
# Kong 3.9.5 and Vanguard side by side in one container: one worker each, one upstream.
cd /opt/vg
pss() { local total=0; for pid in "$@"; do total=$((total + $(awk '/^Pss:/{print $2}' /proc/$pid/smaps_rollup))); done; echo $total; }
wait_port() { for i in $(seq 1 200); do (exec 3<>/dev/tcp/127.0.0.1/$1) 2>/dev/null && return; sleep 0.1; done; echo "port $1 not ready"; }
./vanguard-loadgen serve --listen 127.0.0.1:19000 --body-bytes 256 > /tmp/upstream.log 2>&1 &
DATABASE_URL=postgres://admin:shh@192.168.73.2:5432/vanguard_proxy_bench VANGUARD_PROXY_ADDR=127.0.0.1:18010 \
  VANGUARD_ADMIN_ENABLED=false RUST_LOG=warn ./vanguard-proxy > /tmp/vanguard.log 2>&1 &
VG=$!
export KONG_DATABASE=off KONG_DECLARATIVE_CONFIG=/opt/vg/2026-12-15-kong-comparison.kong.yml KONG_NGINX_WORKER_PROCESSES=1 \
  KONG_PROXY_LISTEN="127.0.0.1:18000, 127.0.0.1:18080 http2" KONG_ADMIN_LISTEN=off \
  KONG_PROXY_ACCESS_LOG=off KONG_LOG_LEVEL=warn KONG_PREFIX=/tmp/kong
kong start > /tmp/kong-start.log 2>&1 || cat /tmp/kong-start.log
wait_port 18000; wait_port 18010; sleep 2
KONG_PIDS=$(pgrep nginx | tr '\n' ' ')
echo "idle_pss_kb vanguard=$(pss $VG) kong=$(pss $KONG_PIDS) (kong processes: $KONG_PIDS)"
run() { printf '%-8s %-4s %s\n' $1 $2 "$(./vanguard-loadgen "${@:3}" --duration 5 --warmup 1 | head -3 | tr '\n' ' ' | sed -E 's/.*requests=([0-9]+) errors=([0-9]+) rps=([0-9]+).*p50=([0-9]+).*p99=([0-9]+) .*statuses (.*)/rps=\3 p50=\4 p99=\5 errors=\2 statuses=\6/')"; }
GRPC=(--header 'content-type: application/grpc')
for round in 1 2 3; do
  echo "-- round $round"
  for gw in vanguard kong; do
    if [ $gw = vanguard ]; then h1=18010; h2=18010; else h1=18000; h2=18080; fi
    run $gw h1 --url http://127.0.0.1:$h1/plain --connections 32
    run $gw h2c --url http://127.0.0.1:$h2/gplain --http2 --connections 4 --streams 8 "${GRPC[@]}"
  done
done
echo "loaded_pss_kb vanguard=$(pss $VG) kong=$(pss $KONG_PIDS)"
kong stop > /dev/null 2>&1; kill $VG
