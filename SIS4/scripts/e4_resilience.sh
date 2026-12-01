#!/usr/bin/env bash
# E4: failure injection. Each scenario runs with the resilience feature ON and OFF (same load, same fault, same moment).
source "$(dirname "$0")/lib.sh"
trap 'pkill -CONT -u bench -x postgres; pkill -CONT -u bench -x redis-server' EXIT
hang_pg()   { pkill -STOP -u bench -x postgres; }
unhang_pg() { pkill -CONT -u bench -x postgres; }
hang_redis()   { kill -STOP $(pgrep -u bench -f "redis-server \*:6379"); }
unhang_redis() { kill -CONT $(pgrep -u bench -f "redis-server \*:6379"); }
wait_marker() { while [ ! -s "$1" ]; do sleep 0.1; done; }

# ---- S2: the database hangs (process frozen, connections accepted but never answered) for 15 s during a read load
s2() { local name=$1; shift
  stop_all; redis-cli -p 6379 flushall >/dev/null; rm -f $RES/raw/$name.marker
  start_svc api-$name 9090 MODE=api GRPC_PORT=50051 CACHE_FRESH_MS=3000 DB_SOCKET_TIMEOUT_S=2 MAX_INFLIGHT=512 "$@" || exit 1
  PRIME_MODE=get prime
  sample $RES/raw/$name.samples.csv 9090 62
  loadgen --target 127.0.0.1:50051 --mode get --stages 500:40 --warmup 15 --threads 2 --channels 8 --keys 200000 --zipf 1.0 --timeout-ms 2000 \
          --start-marker $RES/raw/$name.marker --label $name --out $RES/raw/$name.json --timeline $RES/raw/$name.timeline.csv > /dev/null &
  LG=$!; wait_marker $RES/raw/$name.marker
  sleep 10; hang_pg; sleep 15; unhang_pg; wait $LG; wait $SAMPLER 2>/dev/null; echo "$name done"; }

# ---- S3: Redis (cache + idempotency gate) hangs for 15 s during a mixed load (the queue lives on a separate Redis and stays up)
s3() { local name=$1; shift
  stop_all; redis-cli -p 6379 flushall >/dev/null; rm -f $RES/raw/$name.marker
  start_svc all-$name 9090 MODE=api GRPC_PORT=50051 REDIS_TIMEOUT_MS=300 CACHE_FRESH_MS=30000 MAX_INFLIGHT=512 "$@" || exit 1
  PRIME_MODE=get prime
  sample $RES/raw/$name.samples.csv 9090 62
  loadgen --target 127.0.0.1:50051 --mode mixed --get-fraction 0.6 --stages 500:40 --warmup 15 --threads 2 --channels 8 --keys 200000 --zipf 1.0 --timeout-ms 2000 \
          --start-marker $RES/raw/$name.marker --label $name --out $RES/raw/$name.json --timeline $RES/raw/$name.timeline.csv > /dev/null &
  LG=$!; wait_marker $RES/raw/$name.marker
  sleep 10; hang_redis; sleep 15; unhang_redis; wait $LG; wait $SAMPLER 2>/dev/null; echo "$name done"; }

# ---- S1: the email/push provider is down for 60 s while 300 events/s are submitted for 20 s
s1() { local name=$1; shift
  stop_all; reset_data; rm -f $RES/raw/$name.marker
  start_svc svc-$name 9090 MODE=all GRPC_PORT=50051 PROVIDER_LATENCY_MS=20 PROVIDER_JITTER_MS=0 PROVIDER_PERMANENT_SHARE=0 MAX_DELIVERY_ATTEMPTS=5 BREAKER_OPEN_MS=2000 RETRY_POLL_MS=250 MAX_INFLIGHT=512 "$@" || exit 1
  X0=$(xact); sample $RES/raw/$name.samples.csv 9090 150
  curl -s "localhost:9090/chaos?provider_fail=1.0&provider_latency_ms=20" >/dev/null     # provider down from the start
  loadgen --target 127.0.0.1:50051 --mode submit --stages 300:20 --warmup 0 --threads 2 --channels 4 --timeout-ms 2000 \
          --label $name --out $RES/raw/$name.json --timeline $RES/raw/$name.timeline.csv > /dev/null
  sleep 40; curl -s "localhost:9090/chaos?provider_fail=0&provider_latency_ms=20" >/dev/null   # provider back after ~63 s
  for i in $(seq 1 70); do
    left=$($PSQL -c "SELECT count(*) FROM deliveries WHERE event_id LIKE 'ld-%' AND status IN ('queued','retry')"); [ "$left" = 0 ] && break; sleep 1
  done
  $PSQL -c "SELECT status||'='||count(*) FROM deliveries WHERE event_id LIKE 'ld-%' GROUP BY status ORDER BY 1" | tr '\n' ' ' > $RES/raw/$name.final.txt
  curl -s localhost:9090/metrics | grep -E "sis4_(provider_calls_total|worker_(sent|failed|parked|retry_scheduled|dlq)_total)" > $RES/raw/$name.metrics.txt
  echo "db_xacts=$(( $(xact) - X0 ))" >> $RES/raw/$name.metrics.txt
  kill $SAMPLER 2>/dev/null; wait $SAMPLER 2>/dev/null; echo "$name: $(cat $RES/raw/$name.final.txt)"; }

for sc in ${SCENARIOS:-s2 s3 s1}; do
  case $sc in
    s2) s2 e4_s2_full       SERVE_STALE=true  BREAKER_ENABLED=true
        s2 e4_s2_nostale    SERVE_STALE=false BREAKER_ENABLED=true
        s2 e4_s2_none       SERVE_STALE=false BREAKER_ENABLED=false DB_BULKHEAD=100000;;
    s3) s3 e4_s3_breaker    BREAKER_ENABLED=true
        s3 e4_s3_nobreaker  BREAKER_ENABLED=false;;
    s1) s1 e4_s1_breaker    BREAKER_ENABLED=true
        s1 e4_s1_nobreaker  BREAKER_ENABLED=false;;
  esac
done
stop_all
