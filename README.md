# Notification Service - SIS #4 (scale-out and resilience)

Caching, asynchronous processing, resilience patterns, Kubernetes manifests with autoscaling, a load test and a bottleneck analysis.
**The document to submit is [`REPORT.md`](REPORT.md)** (results, analysis, limits). Raw data: `results/raw/`, tables: `results/summary.md`, charts: `results/charts/`.

> Status in one line: code + 41 tests + load tests were **run**; Kafka and Kubernetes (incl. HPA) were **written but not executed** (no broker/cluster in the build environment). The queue used for all measurements is a Redis-Streams stand-in with the same contract.

## How a request flows

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API pod
    participant R as Redis
    participant Q as Queue (Kafka / Redis Streams)
    participant W as Worker pod
    participant DB as PostgreSQL
    participant P as Provider
    C->>A: SubmitEvent(event_id, ...)
    A->>R: GET idem:event_id (fail-open)
    A->>Q: publish (waits for broker ack)
    A->>R: SET idem:event_id = fingerprint
    A-->>C: QUEUED
    Q->>W: batch of events
    W->>DB: INSERT ... ON CONFLICT DO NOTHING (one commit per batch)
    W->>P: send (bulkhead + breaker + retry)
    P-->>W: ok / error
    W->>DB: UPDATE status (batch)
    W->>R: write-through status
    W->>Q: acknowledge batch (only now)
```

```mermaid
flowchart TD
    G["GetNotification(event_id)"] --> H{"fresh entry in Redis?"}
    H -- yes --> R1["answer from cache"]
    H -- no --> S["single-flight: ONE DB query for all concurrent misses"]
    S --> D{"DB answered?"}
    D -- yes --> W["store in cache, answer"]
    D -- "no (down / breaker open / bulkhead full)" --> T{"stale copy exists?"}
    T -- yes --> ST["answer with stale=true"]
    T -- no --> U["UNAVAILABLE (fast)"]
```

## Resilience patterns

```mermaid
stateDiagram-v2
    [*] --> CLOSED
    CLOSED --> OPEN: failure rate >= 50% over the last 50 calls (min 20)
    OPEN --> HALF_OPEN: after BREAKER_OPEN_MS
    HALF_OPEN --> CLOSED: probe calls succeed
    HALF_OPEN --> OPEN: a probe fails
```

| Pattern | Protects against | Default |
|---|---|---|
| Circuit breaker (redis, db, bus, provider) | calling a sick dependency, waiting for its timeouts | 50 % of 50 calls, open 5 s, 3 probes |
| Bulkhead | a slow dependency taking all threads | DB = pool size, bus 128 |
| Retry + backoff + jitter | transient errors without retry storms | in-process 2 tries; persisted retries 2 s x 2^n (max 60 s), 5 attempts |
| Rate limit / in-flight cap | overload becoming a queue of timeouts | `RATE_LIMIT_RPS`, `MAX_INFLIGHT` (256) |
| Idempotency (Redis + DB key) | duplicates from retries and redelivery | 24 h key |
| Stale-while-error | DB outage | `SERVE_STALE=true` |
| DLQ | poison / exhausted messages | `<topic>.dlq` |

## Deployment

```mermaid
flowchart LR
    I["Ingress / gRPC client<br/>(round_robin over headless Service)"] --> A1["api pod"] & A2["api pod"] & A3["api pod ..."]
    A1 & A2 & A3 --> K[("Kafka<br/>6 partitions")]
    K --> W1["worker pod"] & W2["worker pod"] & W3["worker pod ..."]
    A1 & A2 & A3 --> RD[("Redis")]
    W1 & W2 & W3 --> PG[("PostgreSQL")]
    HA["HPA api: CPU 60%, 2-10"] -.-> A1
    HW["HPA worker: CPU 70% (or KEDA on Kafka lag), 2-6"] -.-> W1
```

## Run it

Requirements: JDK 17+, Redis, PostgreSQL 16, a non-root user. In the build sandbox the sources are compiled against OS-packaged jars with `cp.sh`; on your machine `mvn -DskipTests package` should work (the pom was **not** run, because Maven Central was unreachable there).

```bash
./scripts/local-infra.sh start && ./scripts/local-infra.sh seed        # Redis 6379 (+6380 queue), Postgres 5432/sis4, 200k seed rows
MODE=all PG_USER=$USER BUS_REDIS_PORT=6380 ./scripts/run.sh            # one process: API + worker; gRPC :50051, admin :9090
curl localhost:9090/readyz ; curl localhost:9090/metrics | head
# load a bit
java -cp "build/classes:$(bash cp.sh)" sis4.load.LoadGen --target 127.0.0.1:50051 --mode submit --stages 500:10 --warmup 3
```

Tests (41): `ResilienceTest` (breaker, bulkhead, retry, rate limiter, fake clock), `RedisLayerTest` (client, cache, single-flight, queue contract; needs Redis), `PipelineTest` (whole service; needs Redis + PostgreSQL).

Real Kafka + everything in containers: `docker compose up --build --scale worker=3`. Kubernetes: `kubectl apply -k k8s/` (needs metrics-server for the HPA). **Neither was executed here.**

## Configuration (environment variables)

| Variable | Default | Meaning |
|---|---|---|
| `MODE` | all | `api`, `worker` or `all` |
| `BUS` | redis | `redis` (stand-in) or `kafka` (needs the `kafka` Maven profile) |
| `CACHE_ENABLED`, `CACHE_FRESH_MS` | true, 10000 | status cache and its fresh window |
| `SERVE_STALE` | true | serve a stale cached status when the DB is down |
| `BREAKER_ENABLED` | true | `false` = never open (for experiments) |
| `SUBMIT_MODE` | async | `sync` = write to the DB inside the request (baseline) |
| `MAX_INFLIGHT`, `RATE_LIMIT_RPS` | 256, off | load shedding |
| `PROVIDER_LATENCY_MS`, `PROVIDER_FAIL_RATE`, `PROVIDER_CONCURRENCY` | 20, 0, 32 | simulated provider |
| `CHAOS_ENABLED` | false | `/chaos?provider_fail=1.0` on the admin port |
| `PG_HOST/PORT/DB/USER/PASSWORD`, `REDIS_HOST/PORT`, `DB_POOL_SIZE` | local | connections |

## Layout

| Path | Content |
|---|---|
| `src/main/java/sis4/{api,cache,bus,db,worker,resilience,obs,load}` | service, queue abstraction, cache, workers, patterns, metrics, load generator |
| `gen/`, `scripts/build.sh` | checked-in generated protobuf/gRPC sources + a no-Maven build script (sandbox style) |
| `src/kafka/java` | `KafkaEventBus` (**untested**) |
| `src/test/java/sis4` | 41 tests |
| `k8s/`, `Dockerfile`, `docker-compose.yml`, `pom.xml` | deployment (**not executed**) |
| `scripts/e1..e4_*.sh`, `scripts/lib.sh`, `scripts/sampler.py` | the experiments |
| `analysis/analyze.py`, `analysis/charts.py` | raw data -> `results/summary.md`, `results/charts` |
| `results/raw` | every raw measurement (JSON summaries, per-second timelines, samples, logs) |
