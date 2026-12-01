#!/usr/bin/env bash
# E3: scale-out of the asynchronous stage. The SAME backlog is drained by N = 1, 2, 3 worker processes (separate JVMs, one consumer group).
# The simulated provider answers in 100 ms and each worker keeps at most 16 calls in flight => one worker can do at most ~160 deliveries/s while
# mostly WAITING on the provider (little CPU). That is what makes scale-out visible on a 2-CPU box; CPU-bound work would not scale here.
source "$(dirname "$0")/lib.sh"
for n in ${WORKERS:-1 2 3}; do
  tag=e3_workers$n
  stop_all; reset_data
  # 1) build the backlog with NO worker running (the queue absorbs it: this is the point of the asynchronous design)
  start_svc api$n 9090 MODE=api GRPC_PORT=50051 MAX_INFLIGHT=512 || exit 1
  PRIME_MODE=submit prime
  loadgen --target 127.0.0.1:50051 --mode submit --stages 2000:5 --warmup 0 --threads 2 --channels 4 --timeout-ms 2000 --label $tag --out $RES/raw/$tag.submit.json > /dev/null
  stop_all
  total=$(redis-cli -p 6380 XLEN notification-events)
  # 2) start N workers, wait until all are ready, then watch the backlog drain
  ports=""
  for i in $(seq 1 $n); do
    start_svc worker$n-$i $((9100+i)) MODE=worker PROVIDER_LATENCY_MS=100 PROVIDER_JITTER_MS=0 PROVIDER_CONCURRENCY=16 WORKER_BATCH=16 PROVIDER_FAIL_RATE=0 || exit 1
    ports="$ports,$((9100+i))"
  done
  sample $RES/raw/$tag.samples.csv ${ports#,} 200
  echo "t,sent,backlog" > $RES/raw/$tag.progress.csv
  t0=$(date +%s.%N)
  while :; do
    sent=0; for p in ${ports//,/ }; do v=$(curl -s localhost:$p/metrics | awk '/^sis4_worker_sent_total /{print $2}'); sent=$((sent + ${v:-0})); done
    echo "$(echo "$(date +%s.%N) - $t0" | bc),$sent,$((total - sent))" >> $RES/raw/$tag.progress.csv
    [ "$sent" -ge "$total" ] && break; [ "$(echo "$(date +%s.%N) - $t0 > 170" | bc)" = 1 ] && break; sleep 1
  done
  kill $SAMPLER 2>/dev/null; wait $SAMPLER 2>/dev/null
  echo "$tag: events=$total last=$(tail -1 $RES/raw/$tag.progress.csv)"
done
stop_all
