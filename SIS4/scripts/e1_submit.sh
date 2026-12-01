#!/usr/bin/env bash
# E1: accept path. SYNC (INSERT + commit per request = "no queue" baseline) vs ASYNC (publish to the queue, then ack).
source "$(dirname "$0")/lib.sh"
for variant in ${VARIANTS:-sync async}; do
  stop_all; reset_data
  start_svc api-$variant 9090 MODE=api GRPC_PORT=50051 SUBMIT_MODE=$variant MAX_INFLIGHT=512 || exit 1
  prime   # JIT / pool / connection warm-up at a gentle rate; discarded
  for rate in ${RATES:-1000 2000 3000 4000}; do
    run_level e1_${variant}_${rate} 30 --target 127.0.0.1:50051 --mode submit --stages $rate:12 --warmup 8 --threads 2 --channels 8 --timeout-ms 2000
  done
done
stop_all
