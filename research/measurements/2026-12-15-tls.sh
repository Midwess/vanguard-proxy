#!/bin/zsh
# Task 5.7: TLS handshake cost, HTTPS throughput, and RSS (release builds, one worker).
# Usage: GATEWAY=<release vanguard-proxy> LOADGEN=<release vanguard-loadgen> OUT=<dir> \
#        DATABASE_URL=<bench database with /plain (http) and /gplain (grpc) routes> \
#        zsh research/measurements/2026-12-15-tls.sh
set -u
G=${GATEWAY:?set GATEWAY}
L=${LOADGEN:?set LOADGEN}
S=${OUT:?set OUT}
: ${DATABASE_URL:?set DATABASE_URL}
export RUST_LOG=warn VANGUARD_ADMIN_ENABLED=false VANGUARD_PROXY_ADDR=127.0.0.1:18000

# An EC P-256 CA and a leaf for gateway.test, like the certificates tests generate.
C=$S/certs; rm -rf $C; mkdir -p $C
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 2 \
  -keyout $C/ca.key -out $C/ca.crt -subj /CN=bench-ca \
  -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign 2>/dev/null
openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
  -keyout $C/tls.key -out $C/tls.csr -subj /CN=gateway.test 2>/dev/null
printf 'subjectAltName=DNS:gateway.test\nbasicConstraints=CA:FALSE\nkeyUsage=digitalSignature\nextendedKeyUsage=serverAuth\n' > $C/leaf.ext
openssl x509 -req -in $C/tls.csr -CA $C/ca.crt -CAkey $C/ca.key -CAcreateserial \
  -out $C/tls.crt -days 2 -extfile $C/leaf.ext 2>/dev/null

$L serve --listen 127.0.0.1:19000 --body-bytes 256 > $S/upstream.log 2>&1 &
UP=$!
rss() { ps -o rss= -p $1 | tr -d ' '; }
wait_ready() { for i in {1..50}; do curl -s -o /dev/null http://127.0.0.1:18000/ && break; sleep 0.1; done; sleep 1; }

# Idle RSS with HTTPS off, then on (same binary and routes).
$G > /dev/null 2>&1 & P=$!; wait_ready
echo "idle_rss_kb tls=off $(rss $P)"; kill -TERM $P; wait $P 2>/dev/null

export VANGUARD_TLS_ENABLED=true VANGUARD_TLS_ADDR=127.0.0.1:18443 \
  VANGUARD_TLS_CERT=$C/tls.crt VANGUARD_TLS_KEY=$C/tls.key
/usr/bin/time -l $G > /dev/null 2> $S/gateway-time.txt & T=$!; wait_ready
P=$(pgrep -P $T vanguard-proxy)
echo "idle_rss_kb tls=on $(rss $P)"
curl -s -o /dev/null -w "smoke https %{http_code} %{http_version}\n" --cacert $C/ca.crt \
  --resolve gateway.test:18443:127.0.0.1 https://gateway.test:18443/plain

TLS=(--ca $C/ca.crt --connect 127.0.0.1:18443)
run() { echo "== $1 $($L ${@:2} --duration 5 --warmup 1 | head -3 | tr '\n' ' ' | sed -E 's/protocol=[^ ]+ connections=[0-9]+ streams=[0-9]+ duration_s=[0-9]+ //; s/latency_us //')"; }
# Reconnect runs open thousands of connections a second; `connection: close` makes the
# gateway close first, and each round waits for TIME_WAIT sockets to clear, so neither
# side runs out of ephemeral ports.
CLOSE=(--header 'connection: close')
for round in 1 2 3; do
  until [ $(netstat -an -p tcp | grep -c TIME_WAIT) -lt 500 ]; do sleep 2; done
  echo "-- round $round"
  run plain-h1      --url http://127.0.0.1:18000/plain --connections 32
  run tls-h1        --url https://gateway.test:18443/plain $TLS --connections 32
  run plain-h2c     --url http://127.0.0.1:18000/gplain --http2 --connections 4 --streams 8
  run tls-h2        --url https://gateway.test:18443/gplain $TLS --http2 --connections 4 --streams 8
  run plain-connect --url http://127.0.0.1:18000/plain --connections 8 --reconnect $CLOSE
  run tls-handshake --url https://gateway.test:18443/plain $TLS --connections 8 --reconnect $CLOSE
done
echo "after_load_rss_kb $(rss $P)"
sleep 3; echo "post_drain_3s_rss_kb $(rss $P)"
kill -TERM $P; wait $T 2>/dev/null; kill $UP
grep -E 'maximum resident set size|peak memory footprint' $S/gateway-time.txt
