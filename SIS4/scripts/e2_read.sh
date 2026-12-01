#!/usr/bin/env bash
# E2: read path (Zipf 1.0 over 200k seeded ids, 25 s warm-up so the cache is populated). Cache OFF vs ON.
source "$(dirname "$0")/lib.sh"
for variant in ${VARIANTS:-off on}; do
  stop_all; redis-cli -p 6379 flushall > /dev/null
  start_svc api-cache$variant 9090 MODE=api GRPC_PORT=50051 CACHE_ENABLED=$([ $variant = on ] && echo true || echo false) CACHE_FRESH_MS=60000 MAX_INFLIGHT=512 || exit 1
  PRIME_MODE=get prime   # JIT / pool / connection warm-up at a gentle rate; discarded
  for rate in ${RATES:-1000 2000 3000 4000}; do
    run_level e2_cache${variant}_${rate} 50 --target 127.0.0.1:50051 --mode get --stages $rate:12 --warmup 25 --threads 2 --channels 8 --keys 200000 --zipf 1.0 --timeout-ms 2000
  done
done
stop_all
