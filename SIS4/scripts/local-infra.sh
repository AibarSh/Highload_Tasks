#!/usr/bin/env bash
# Local Redis (:6379) + PostgreSQL (:5432, db sis4). Run as a NON-root user.  Usage: local-infra.sh start|stop|seed
set -u
DATA=${SIS4_DATA:-$HOME/sis4-data}
PGBIN=$(ls -d /usr/lib/postgresql/*/bin 2>/dev/null | tail -1)
case "${1:-start}" in
  start)
    mkdir -p "$DATA/redis" "$DATA/redis-bus"
    redis-server --port 6379 --save "" --appendonly no --dir "$DATA/redis" --daemonize yes --logfile "$DATA/redis.log" >/dev/null
    redis-server --port 6380 --save "" --appendonly no --dir "$DATA/redis-bus" --daemonize yes --logfile "$DATA/redis-bus.log" >/dev/null
    if [ ! -d "$DATA/pg" ]; then "$PGBIN/initdb" -D "$DATA/pg" -A trust >/dev/null; fi
    "$PGBIN/pg_ctl" -D "$DATA/pg" -o "-p 5432 -k /tmp -c shared_buffers=256MB -c max_connections=200 -c synchronous_commit=on -c listen_addresses=127.0.0.1" \
        -l "$DATA/pg.log" -w start >/dev/null
    "$PGBIN/createdb" -h 127.0.0.1 sis4 2>/dev/null || true
    echo "infra up (redis 6379, bus-redis 6380, postgres 5432/sis4)";;
  stop)
    redis-cli -p 6379 shutdown nosave 2>/dev/null; redis-cli -p 6380 shutdown nosave 2>/dev/null
    "$PGBIN/pg_ctl" -D "$DATA/pg" -m fast stop >/dev/null 2>&1; echo stopped;;
  seed)   # 200k delivered rows for read experiments
    "$PGBIN/psql" -h 127.0.0.1 sis4 -q -c "CREATE TABLE IF NOT EXISTS deliveries (event_id text PRIMARY KEY, recipient_id text NOT NULL, channel smallint NOT NULL, template_id text NOT NULL, payload bytea NOT NULL, status text NOT NULL, attempts int NOT NULL DEFAULT 0, provider_id text, next_attempt_at timestamptz, accepted_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now())" \
      -c "INSERT INTO deliveries(event_id,recipient_id,channel,template_id,payload,status,attempts,provider_id) SELECT 'seed-'||g,'u'||g,1,'welcome','\\x00','sent',1,'prov-seed' FROM generate_series(0,199999) g ON CONFLICT DO NOTHING" \
      -c "ANALYZE deliveries"
    echo seeded;;
esac
