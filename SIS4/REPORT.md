# SIS #4 - Scale-out and resilience: Notification Service

Extends the SIS #2/#3 service (gRPC, idempotent `event_id`, PostgreSQL) with **caching (Redis)**, **asynchronous processing (queue + workers)**,
**resilience patterns**, **Kubernetes deployment with horizontal pod autoscaling**, a **load test** and a **bottleneck analysis**.

## 0. What was run and what was not (read this first)

| Item | Status |
|---|---|
| Service code, 41 JUnit tests (resilience patterns, Redis layer, whole pipeline end to end) | **Run, 41/41 pass** |
| Load tests E1-E4 below (real gRPC traffic, real PostgreSQL 16, real Redis) | **Run, numbers are measured** |
| Queue | **Redis Streams stand-in** behind an `EventBus` interface (consumer groups, ack after processing, redelivery, pending list). **Kafka was not run**: no broker or `kafka-clients` jar could be obtained in the build environment. `KafkaEventBus` (`src/kafka/java`, Maven profile `kafka`) is written to the same contract but has **never been compiled or executed** |
| Kubernetes manifests, HPA, PDB, Dockerfile, docker-compose, `pom.xml` | **Written, not executed** (no cluster, Docker or Maven Central access). YAML was parsed and cross-checked (HPA targets exist and have CPU requests, selectors match labels); nothing was applied. **No HPA scaling event was observed** |
| Scale-out measurement | Worker processes 1/2/3 on one machine (E3). API scale-out could not be shown (see 7.3) |

Everything ran on **one 2-CPU / 8 GB machine** that also hosted the load generator, Redis and PostgreSQL. Absolute numbers are therefore far below
what the design can do on separate hardware; the **comparisons** (A vs B under identical conditions) are what to trust.

## 1. Architecture

```mermaid
flowchart LR
    C["Clients<br/>(gRPC)"] --> API["API pods<br/>validate, idempotency gate,<br/>rate limit, shed load"]
    API -- "1 publish (acks)" --> Q[("Queue<br/>Kafka in prod,<br/>Redis Streams here")]
    API -. "idempotency key, status cache" .-> RD[("Redis cache")]
    Q --> W["Worker pods<br/>batch insert, call provider,<br/>write status"]
    W -- "idempotent insert / status update" --> PG[("PostgreSQL")]
    W -- "bulkhead + breaker + retry" --> P["Email / push provider"]
    W -- "write-through" --> RD
    W -- "poison / exhausted" --> D[("DLQ topic")]
    RT["Retry scheduler<br/>(in each worker)"] -- "SKIP LOCKED claim of due rows" --> PG
    API -- "GetNotification: cache, else DB" --> PG
    HPA["HPA"] -. "scales" .-> API
    HPA -. "scales" .-> W
```

Request flow: **Submit** = validate -> look up idempotency key in Redis (fail-open) -> publish to the queue -> store key -> `QUEUED`. The ack means
"durably accepted by the queue", not "delivered". **Worker** = read batch -> idempotent `INSERT ... ON CONFLICT DO NOTHING` -> skip rows already
sent -> call provider concurrently -> batch `UPDATE` status -> write-through to the cache -> acknowledge the batch. **Get** = fresh cache entry, else
one coalesced DB read, else (DB down) a flagged stale entry.

## 2. What was added

| Area | Mechanism | Where |
|---|---|---|
| Caching | Cache-aside status cache; fresh window with +-10 % jitter; stale copy kept longer for outages; negative cache for unknown ids (short); **single-flight** so N concurrent misses cause 1 DB query; write-through from the worker; every Redis call behind a breaker and never throws (cache failure = miss) | `cache/` |
| Asynchronous processing | `EventBus` abstraction; publish waits for the broker ack; consumer acks only after the DB write; redelivery on failure; poison messages -> `<topic>.dlq` | `bus/`, `worker/Worker.java` |
| Idempotency | `event_id` + SHA-256 payload fingerprint in Redis (fail-open) **and** `PRIMARY KEY` + `ON CONFLICT DO NOTHING` in PostgreSQL (the real guard) | `api/`, `db/` |
| Circuit breakers | Count-based sliding window; CLOSED/OPEN/HALF_OPEN with probes; one per dependency (redis, db, bus, provider). Pool exhaustion of *our own* client is deliberately **not** counted as a dependency failure (see 8.1) | `resilience/CircuitBreaker` |
| Bulkheads | Concurrency caps per dependency so a slow DB cannot take every thread | `resilience/Bulkhead` |
| Retries | Exponential backoff + full jitter, deadline-aware; delivery retries persisted in the DB with `next_attempt_at` (survive restarts), max 5 attempts, then `failed` + DLQ | `resilience/Retry`, `Worker` |
| Load shedding | Token-bucket rate limit + in-flight cap -> `RESOURCE_EXHAUSTED` (fast refusal instead of a growing queue) | `api/`, `RateLimiter` |
| Graceful degradation | Serve stale status flagged `stale=true` when the DB is unavailable; provider down -> *park* deliveries without burning attempts | `NotificationApi`, `Worker` |
| Lifecycle | `/livez`, `/readyz`, `/metrics`; SIGTERM -> fail readiness, drain in-flight RPCs, stop | `Main`, `App`, `AdminServer` |

## 3. Kubernetes and autoscaling (written, not executed)

* `k8s/20-api.yaml`, `30-worker.yaml`: separate Deployments (same image, `MODE=api|worker`) so each tier scales on its own signal; CPU **requests** set (HPA
  percentages are relative to them); startup/liveness/readiness probes; `preStop` sleep + `terminationGracePeriodSeconds: 40` > drain (5 s) + grace (25 s).
* `k8s/40-autoscaling.yaml`: API HPA 2-10 pods at 60 % CPU, fast scale-up, 5-minute scale-down stabilisation; worker HPA 2-6 pods at 70 % CPU, slow scale-down
  (every consumer-group rebalance pauses consumption). `41-keda-lag-scaler.yaml.optional`: scale workers on **Kafka lag**, the true "work waiting" signal.
* `50-pdb.yaml`: PodDisruptionBudgets so node drains never remove every pod.
* gRPC keeps one long-lived HTTP/2 connection, and a ClusterIP Service balances per *connection*: all traffic would pin to one pod. `sis4-api` is therefore a **headless**
  Service (clients use `round_robin` over DNS) - same point as in SIS #2.
* **Sizing from the measurements below (estimates, not verified in a cluster).** The service used about 0.1-0.3 CPU-ms per request at load (section 7.1), so a pod with a
  500 m request at 60 % target (0.3 core) handles very roughly 1,000-1,500 req/s => the SIS #1 peak of 3,000 events/s needs about 3 API pods, and `min 2 / max 10` leaves headroom.
  Workers are bounded by provider latency, not CPU (E3: 16 in-flight x 100 ms = ~160/s per worker). With the SIS #1 provider budget of ~2.8 s, Little's law gives
  3,000 x 2.8 = ~8,400 deliveries in flight at peak: that needs either many more concurrent calls per worker (the demo default of 32 is far too low) or many more workers
  **and more than 6 partitions**, because consumers beyond the partition count sit idle. The demo's `maxReplicas: 6` is capped by its 6 partitions; production needs more partitions and
  higher per-pod concurrency. CPU is also a poor scaling signal for I/O-bound workers, hence the lag-based KEDA option.

## 4. Load-test method

* **Open-loop generator** (`load/LoadGen.java`): sends on a fixed schedule whatever the server does, and measures latency from the **intended** send time, so a stalled server cannot hide
  queueing (no coordinated omission). Latency histogram with 2 % buckets. Failed calls are timed too (error latency).
* Read keys follow a **Zipf (s=1.0)** distribution over 200,000 pre-seeded ids (a few hot keys, long tail). Writes use unique ids.
* Warm-up before every measured level (JIT, connection pools, cache); the warm-up is discarded. 12 s measured per level. Client deadline 2 s.
* 1 Hz sampler records CPU per component (service / PostgreSQL / Redis / load generator), service gauges (in-flight, DB pool, bulkhead, breaker state, backlog).
* DB work is counted with `pg_stat_database.xact_commit` deltas.
* Fault injection: `SIGSTOP`/`SIGCONT` on PostgreSQL or Redis (connections are accepted but never answered - harder than a clean "connection refused"), and a chaos endpoint
  that makes the simulated provider fail. Each fault is run **with the protection ON and OFF**, same load, same moment.

## 5. Results

### 5.1 Accept path: synchronous DB write vs queue (E1)

#### E1 - accept path: synchronous DB write vs queue (async)
| variant | offered req/s | ok req/s | errors | p50 ms | p95 ms | p99 ms | DB txn / s | CPU ms/req: service | postgres | redis | load-gen | system CPU % |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| sync | 1000 | 1000 | 0  | 2.5 | 41.5 | 105.3 | 1575 | 0.78 | 0.16 | 0.03 | 0.84 | 92 |
| sync | 2000 | 1983 | 200 {'UNAVAILABLE': 200} | 14.0 | 325.6 | 455.9 | 3274 | 0.25 | 0.14 | 0.04 | 0.50 | 93 |
| sync | 3000 | 2524 | 5713 {'DEADLINE_EXCEEDED': 120, 'RESOURCE_EXHAUSTED': 1618, 'UNAVAILABLE': 3975} | 638.4 | 1556.4 | 1787.8 | 3740 | 0.21 | 0.13 | 0.02 | 0.40 | 95 |
| sync | 4000 | 2139 | 22333 {'DEADLINE_EXCEEDED': 7011, 'RESOURCE_EXHAUSTED': 12337, 'UNAVAILABLE': 2985} | 352.5 | 1382.0 | 2359.0 | 4337 | 0.26 | 0.14 | 0.03 | 0.48 | 96 |
| async | 1000 | 1000 | 0  | 1.2 | 4.3 | 11.0 | 0 | 0.70 | 0.00 | 0.08 | 0.89 | 87 |
| async | 2000 | 2000 | 0  | 1.2 | 15.4 | 43.2 | 0 | 0.28 | 0.00 | 0.07 | 0.54 | 91 |
| async | 3000 | 3000 | 0  | 3.6 | 118.6 | 228.0 | 0 | 0.22 | 0.00 | 0.04 | 0.36 | 93 |
| async | 4000 | 3596 | 4845 {'DEADLINE_EXCEEDED': 228, 'RESOURCE_EXHAUSTED': 3887, 'UNAVAILABLE': 730} | 150.4 | 578.2 | 691.1 | 0 | 0.18 | 0.00 | 0.05 | 0.32 | 100 |

Before the fix for "local pool exhaustion counted as a dependency failure" (first async pass, kept as raw/pre_e1_async_*):

| offered req/s | ok req/s | errors | p99 ms |
|---:|---:|---|---:|
| 1000 | 1000 | 0  | 11 |
| 2000 | 2000 | 0  | 139 |
| 3000 | 3000 | 0  | 503 |
| 4000 | 2261 | 20864 {'RESOURCE_EXHAUSTED': 400, 'UNAVAILABLE': 20464} | 301 |
![E1](results/charts/e1_submit_p99.png)

The synchronous design (INSERT + commit per request) starts failing between 2,000 and 3,000 req/s here; the queue-based path carries 3,000 req/s with no errors and a p99 about
8-10x lower at equal load (11 vs 105 ms at 1,000 req/s, 43 vs 456 ms at 2,000, 228 vs 1,788 ms at 3,000). At 4,000 req/s both degrade, but the queue path keeps ~3,600 req/s of successful answers against ~2,100 for the synchronous path, and a smaller share of its failures are timeouts
(5 % `DEADLINE_EXCEEDED` versus 31 % for the synchronous path; the rest are fast refusals).

### 5.2 Read path: cache off vs on (E2)

#### E2 - read path: cache off vs on (Zipf 1.0, 200k keys, warm)
| variant | offered req/s | ok req/s | errors | p50 ms | p95 ms | p99 ms | DB txn / s | CPU ms/req: service | postgres | redis | load-gen | system CPU % |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| cacheoff | 1000 | 1000 | 0  | 1.0 | 1.7 | 4.5 | 3065 | 0.70 | 0.09 | 0.00 | 0.93 | 90 |
| cacheoff | 2000 | 2000 | 0  | 0.7 | 2.4 | 7.0 | 6109 | 0.28 | 0.08 | 0.00 | 0.55 | 94 |
| cacheoff | 3000 | 3000 | 0  | 0.7 | 3.6 | 8.9 | 9065 | 0.23 | 0.07 | 0.00 | 0.35 | 99 |
| cacheoff | 4000 | 4000 | 0  | 1.3 | 10.4 | 23.9 | 12033 | 0.11 | 0.04 | 0.00 | 0.34 | 98 |
| cacheon | 1000 | 1000 | 0  | 1.0 | 1.5 | 3.4 | 1051 | 0.72 | 0.04 | 0.04 | 0.98 | 91 |
| cacheon | 2000 | 2000 | 0  | 0.8 | 3.3 | 32.1 | 1728 | 0.32 | 0.03 | 0.04 | 0.56 | 96 |
| cacheon | 3000 | 3000 | 0  | 0.7 | 2.8 | 7.7 | 2246 | 0.23 | 0.03 | 0.03 | 0.36 | 97 |
| cacheon | 4000 | 4000 | 0  | 0.9 | 5.1 | 14.5 | 4086 | 0.12 | 0.03 | 0.01 | 0.32 | 98 |
![E2](results/charts/e2_db_load.png)

With a **warm** cache the database sees about 3-4x fewer transactions (e.g. 6,109 -> 1,728 per second at 2,000 req/s) and PostgreSQL's CPU per request roughly halves (less so at 4,000 req/s). **Latency did not improve**:
with the database on the same machine, a primary-key lookup costs about as much as a Redis round trip. Over a real network the cache saves a network hop too; here it only
shows as offloaded DB work. Hit ratio falls with load in this test because the Zipf tail is long (200k keys) and the cache TTL is finite.

### 5.3 Scale-out of the asynchronous stage (E3)

Same pre-built backlog (about 12-14k events, queue filled first with no worker running), drained by 1, 2, 3 worker processes. A worker is limited by the 100 ms simulated provider and 16 concurrent calls.

#### E3 - scale-out of the worker stage
| workers | events drained | time s | events/s (total) | events/s (steady, 20%-80%) | speed-up vs 1 | workers CPU s (sum) |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 12353 | 82.8 | 149 | 150 | 1.00x | |
| 2 | 14000 | 47.6 | 294 | 298 | 1.98x | |
| 3 | 13738 | 30.6 | 449 | 442 | 2.94x | |
![E3](results/charts/e3_scaleout.png)

Throughput scales almost linearly (1.98x with 2 workers, 2.94x with 3) because the stage waits on the provider and uses little CPU. This is **worker** scale-out only; it says nothing about
CPU-bound scaling, which a 2-CPU machine cannot show.

### 5.4 Failure injection (E4)

#### E4-S2 - database frozen for 15 s during a 500 req/s read load
Fault window = seconds 10-25 of the measured period. Latencies are medians of the per-second values; "ok" latency covers successful calls only, "error" latency is how long a FAILED call took before the client saw the error (fail-fast vs fail-slow).

| variant | window | requests | errors | error % | ok p50 ms | ok p99 ms (median of seconds) | error latency ms (median) |
|---|---|---:|---:|---:|---:|---:|---:|
| cache + stale + breaker | before | 5000 | 9 | 0.2 | 1.5 | 7 | 2013 |
| cache + stale + breaker | FAULT | 7500 | 2654 | 35.4 | 1.1 | 6 | 1 |
| cache + stale + breaker | after | 7500 | 540 | 7.2 | 1.2 | 4 | 1 |
| cache + breaker, no stale | before | 5000 | 26 | 0.5 | 1.4 | 7 | 2013 |
| cache + breaker, no stale | FAULT | 7500 | 7207 | 96.1 | 1.4 | 19 | 1 |
| cache + breaker, no stale | after | 7500 | 1720 | 22.9 | 1.1 | 4 | 1 |
| no stale, no breaker, no bulkhead | before | 5000 | 7 | 0.1 | 1.4 | 8 | 2013 |
| no stale, no breaker, no bulkhead | FAULT | 7500 | 7073 | 94.3 | 1.2 | 7 | 503 |
| no stale, no breaker, no bulkhead | after | 7500 | 2 | 0.0 | 1.2 | 4 | 22 |

| variant | error codes (whole run) | error latency p50 / p95 / p99 ms | stale answers served | breaker opened: db / redis | calls rejected by breaker: db / redis | bulkhead rejected (db) |
|---|---|---|---:|---|---|---:|
| cache + stale + breaker | {'DEADLINE_EXCEEDED': 8, 'UNAVAILABLE': 3195} | 1 / 202 / 278 | 5523 | 3.0 / 0.0 | 8019.0 / 0.0 | 541.0 |
| cache + breaker, no stale | {'DEADLINE_EXCEEDED': 13, 'UNAVAILABLE': 8940} | 1 / 202 / 257 | 0 | 3.0 / 0.0 | 8051.0 / 0.0 | 738.0 |
| no stale, no breaker, no bulkhead | {'DEADLINE_EXCEEDED': 11, 'UNAVAILABLE': 7071} | 503 / 503 / 524 | 0 | 0.0 / 0.0 | 0.0 / 0.0 | 0.0 |
![S2](results/charts/e4_s2_errors.png)

Reading it: while the database is frozen, **cache + stale + breaker** keeps answering ~65 % of reads (those whose id had been read before and so had a cached copy; the rest are ids never seen, which truly cannot be answered).
Without stale serving ~96 % fail. The breakers make failures **fast** (median error latency 1 ms versus ~503 ms when every call waits for a connection timeout) and stop a hung database from tying up
request threads. **The cost is visible too:** after the database comes back, the breaker variants keep failing for a few seconds (the breaker stays open for 5 s before probing), whereas the unprotected variant recovers
at once. That is the standard trade-off; shorter `BREAKER_OPEN_MS` reduces it at the price of more probes against a sick dependency. The `before` rows show ~0.1-0.5 % errors (2 s deadline expiries in the first seconds), unrelated to the fault.

#### E4-S3 - Redis (cache + idempotency gate) frozen for 15 s, mixed 500 req/s
Fault window = seconds 10-25 of the measured period. Latencies are medians of the per-second values; "ok" latency covers successful calls only, "error" latency is how long a FAILED call took before the client saw the error (fail-fast vs fail-slow).

| variant | window | requests | errors | error % | ok p50 ms | ok p99 ms (median of seconds) | error latency ms (median) |
|---|---|---:|---:|---:|---:|---:|---:|
| breaker ON | before | 5000 | 0 | 0.0 | 1.5 | 7 | - |
| breaker ON | FAULT | 7500 | 0 | 0.0 | 1.2 | 8 | - |
| breaker ON | after | 7500 | 0 | 0.0 | 1.2 | 4 | - |
| breaker OFF | before | 5000 | 0 | 0.0 | 1.6 | 6 | - |
| breaker OFF | FAULT | 7500 | 0 | 0.0 | 206.5 | 405 | - |
| breaker OFF | after | 7500 | 0 | 0.0 | 1.2 | 5 | - |

| variant | error codes (whole run) | error latency p50 / p95 / p99 ms | stale answers served | breaker opened: db / redis | calls rejected by breaker: db / redis | bulkhead rejected (db) |
|---|---|---|---:|---|---|---:|
| breaker ON | {} | nan / nan / nan | 0 | 0.0 / 3.0 | 0.0 / 15459.0 | 0.0 |
| breaker OFF | {} | nan / nan / nan | 0 | 0.0 / 0.0 | 0.0 / 0.0 | 0.0 |

Redis hanging costs nothing in correctness (cache = miss, idempotency gate fails open and the database remains the guard), but without the breaker **every request pays the Redis timeout** (median 206 ms instead of 1.2 ms). The breaker
removed that cost entirely.

#### E4-S1 - provider down for ~63 s, 6,000 events submitted at 300/s
| variant | final status in DB | provider calls | parked (not attempted) | retries scheduled | DLQ | DB transactions (whole run) | submit errors | submit p99 ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| breaker ON | sent=6000 | 6262 | 8366 | 131 | 0 | 7260 | 0 | 1354.9 |
| breaker OFF | failed=5178 sent=822 | 59196 | 0 | 24000 | 5178 | 1315 | 0 | 1156.4 |

With the provider down for ~63 s, the breaker variant delivered **all 6,000** events after recovery (nothing failed), calling the dead provider ~6,300 times. Without it each delivery burned its 5 attempts
against the dead provider (~59,000 calls, about 9x more) and **~86 % ended permanently `failed` / in the DLQ**, although the provider came back. The accept path was unaffected in both cases (0 submit errors): the asynchronous design isolates
clients from provider outages. (Submit p99 here includes JVM cold start; there is no warm-up in this scenario, so do not read it as steady state.) The breaker variant uses more DB transactions (it keeps polling parked rows
every breaker cycle); that overhead is bounded (~7,300 transactions over the run versus ~1,300, about 50/s) and the number of park operations was 24x higher before the fix in 8.2.

## 6. Bottleneck analysis

Order of bottlenecks as the load rises, with the evidence for each:

1. **CPU of the whole machine (the first and universal limit here).** System CPU was 87-100 % in every level of E1/E2 (table columns "system CPU %"). The load generator itself costs 0.3-0.9 CPU-ms per request, comparable
   to the service (0.1-0.7) - so on this box roughly half of the CPU measures the test, not the design. Per-request CPU falls as rate rises (fixed JVM/timer overhead amortised), so cost per request at the
   top level (about 0.1-0.3 ms service CPU) is the figure to use for sizing, not the 1,000 req/s level.
2. **The synchronous database write (removed by the queue).** In E1 sync, the DB pool (16 connections) was full at 2,000+ req/s (`sis4_db_pool_active` reached 16/16 at every sync level; in-flight requests climbed to 393-415 at 3,000-4,000 req/s) and latency exploded
   from p99 105 ms to ~1.8-2.4 s; PostgreSQL commit cost per request is paid inside the client's latency. Fix applied: accept = one queue publish; DB writes happen in the worker as **batches**
   (one commit per batch). Measured effect: 3,000 req/s with 0 errors and ~0 DB transactions on the accept path (the few counted are background).
3. **The Redis round trip on the accept path.** After removing the DB, the accept path is bounded by queue publish (XADD) and the idempotency check. With a replicated Kafka producer (`acks=all`) this step is the
   latency floor of the accept path; batching (`linger.ms`) trades ~5 ms for throughput. Not measurable here (no Kafka).
4. **Hot reads hitting the database (offloaded by the cache).** E2: database transactions per second drop about 3-4x. The benefit is DB headroom, not latency, on a local database.
5. **The downstream provider (the true throughput limit of delivery).** One worker is capped by `concurrency / provider latency` (160/s here). Throughput is bought with in-flight calls and worker count, not CPU
   (E3). At the SIS #1 provider latency this is the dominant sizing factor (section 3).
6. **Dependency failure modes** (E4): without a breaker, a hung dependency converts into latency (every call waits for its timeout) or into permanent data loss (provider outage burning retries); with the patterns it converts
   into fast, bounded, partly-degraded answers and nothing lost.

## 7. Interpretation limits

* **7.1** One 2-CPU machine runs generator + service + Redis + PostgreSQL: all absolute throughput numbers are lower bounds of the design's capacity. CPU-per-request figures are approximations from the busiest 10-second window of each run.
* **7.2** The queue is a single-node Redis stream: it is neither replicated nor partitioned, so durability and key ordering are weaker than Kafka's. The Kafka adapter is untested.
* **7.3** API scale-out (more API pods) was not demonstrated: with the CPU already saturated by one pod plus the generator, a second pod on the same cores cannot show a gain. Extrapolations to pod counts in section 3 are
  estimates from measured CPU per request.
* **7.4** The provider is simulated (latency and failure rate are knobs). Real providers rate-limit and fail in more ways.
* **7.5** E1-E3 were measured on the build just before two small final edits (load generator now also times failed calls; the retry scheduler no longer polls while the provider breaker is open). Those edits do not touch
  the E1-E3 paths. E4 was re-run on the final code. All 41 tests pass on the final code.
* **7.6** Single run per cell (no repetitions): differences smaller than about 20 % should not be quoted. Latency-percentile resolution is about 2 %.
* **7.7** Delivery is **at-least-once**: if a worker crashes after the provider call but before the status write, the message is delivered again and the provider may be called twice. A provider-side idempotency key
  closes this window; the simulated provider has none.

## 8. Problems the load tests found (and what was changed)

1. **Breakers amplified overload.** At 4,000 req/s the first async run showed ~20,000 `UNAVAILABLE`: the bus and redis breakers had **opened** and refused everything for 5 s, because "my own connection pool is full" was
   counted as a dependency failure. Fix: a distinct `PoolExhaustedException`, not counted by the breakers; local overload now sheds load instead. Re-run: zero breaker openings (before/after tables in 5.1; raw files `raw/pre_e1_async_*`).
2. **Retry scheduler churn while the provider was down.** Parked deliveries were re-claimed and re-parked ~205,000 times in a 63 s outage. Fix: skip claiming while the provider breaker is OPEN -> 8,366 parks (-96 %).
3. **Load-generator blind spot.** Failed calls were not timed, hiding fail-fast vs fail-slow. Fixed; E4 re-run.
4. **Test-harness bugs fixed before results were trusted:** the first scale-out run mixed up ports and submitted against a cold service; the first runs restarted the service before the previous one had released its ports.
   Discarded and re-run.

## 9. Reproduce

```bash
# prerequisites: JDK 17+, Redis, PostgreSQL 16, protoc + gRPC-Java (or `mvn -DskipTests package`), run as a non-root user
./scripts/local-infra.sh start && ./scripts/local-infra.sh seed       # Redis :6379/:6380, Postgres :5432, 200k seed rows
# unit + end-to-end tests: 41 tests (see README)
./scripts/e1_submit.sh; ./scripts/e2_read.sh; ./scripts/e3_scaleout.sh; ./scripts/e4_resilience.sh   # ~35 min total
python3 analysis/analyze.py && python3 analysis/charts.py              # -> results/summary.md, results/charts/*.png
```
