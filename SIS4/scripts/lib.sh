#!/usr/bin/env bash
# Shared helpers for the experiment scripts (run as the non-root user). Everything is local: Redis, Postgres, services, load generator.
ROOT=/home/claude/sis4; RES=$ROOT/results; CP=$(bash $ROOT/cp.sh)
PGBIN=$(ls -d /usr/lib/postgresql/*/bin | tail -1)
PSQL="$PGBIN/psql -h 127.0.0.1 sis4 -tA"
mkdir -p $RES/raw
declare -a PIDS=()

# start_svc NAME ADMIN_PORT ENV=... ; GRPC_PORT is taken from env if given
start_svc() { local name=$1 admin=$2 i; shift 2
  env DRAIN_MS=0 GRACE_MS=2000 "$@" ADMIN_PORT=$admin PG_USER=bench BUS_REDIS_PORT=6380 CHAOS_ENABLED=true \
    setsid nohup java -Xms128m -Xmx${HEAP:-384m} -XX:+UseSerialGC -cp "$ROOT/build/classes:$CP" sis4.Main > $RES/raw/$name.log 2>&1 < /dev/null &
  PIDS+=($!); for i in $(seq 1 60); do curl -sf localhost:$admin/readyz >/dev/null && return 0; sleep 0.25; done; echo "service $name failed to start"; return 1; }
stop_all() { pkill -f "[s]is4.Main"; for i in $(seq 1 40); do pgrep -f "[s]is4.Main" >/dev/null || break; sleep 0.25; done; PIDS=(); }
reset_data() { # clean slate: queue, cache and every row that is not a seed row
  redis-cli -p 6379 flushall >/dev/null; redis-cli -p 6380 flushall >/dev/null
  $PSQL -c "DELETE FROM deliveries WHERE event_id NOT LIKE 'seed-%'" >/dev/null
  $PSQL -c "VACUUM ANALYZE deliveries" >/dev/null; }
loadgen() { java -cp "$ROOT/build/classes:$CP" sis4.load.LoadGen "$@" 2>/dev/null; }
sample() { python3 $ROOT/scripts/sampler.py "$@" & SAMPLER=$!; }

xact() { $PSQL -c "SELECT xact_commit FROM pg_stat_database WHERE datname='sis4'"; }
# run_level TAG SECS LOADGEN_ARGS... : one measured level with 1 Hz sampling, DB transaction count and loadgen summary
run_level() { local tag=$1 secs=$2; shift 2
  local x0=$(xact); sample $RES/raw/$tag.samples.csv ${SAMPLE_PORTS:-9090} $secs
  loadgen "$@" --label $tag --out $RES/raw/$tag.json --timeline $RES/raw/$tag.timeline.csv > /dev/null
  wait $SAMPLER 2>/dev/null; local x1=$(xact); echo "{\"db_xacts\": $((x1-x0))}" > $RES/raw/$tag.extra.json
  python3 - <<PY
import json;d=json.load(open("$RES/raw/$tag.json"));l=d["latency_ms"];e=json.load(open("$RES/raw/$tag.extra.json"))
print("$tag: ok_rps",d["achieved_ok_rps"],"err",d["errors"],d["error_codes"],"p50",l["p50"],"p95",l["p95"],"p99",l["p99"],"db_xacts",e["db_xacts"])
PY
}

prime() { loadgen --target 127.0.0.1:50051 --mode ${PRIME_MODE:-submit} --stages 400:10 --warmup 0 --threads 2 --channels 8 --keys 200000 --timeout-ms 2000 --label prime > /dev/null; }
