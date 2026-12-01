-- SIS #4 delivery table. Indexes follow the SIS #3 findings: the primary key serves dedupe AND status reads,
-- and the PARTIAL index covers only the pending rows the retry scheduler polls.
CREATE TABLE IF NOT EXISTS deliveries (
    event_id        text        PRIMARY KEY,
    recipient_id    text        NOT NULL,
    channel         smallint    NOT NULL,
    template_id     text        NOT NULL,
    payload         bytea       NOT NULL,
    status          text        NOT NULL,                 -- queued | retry | sent | failed
    attempts        int         NOT NULL DEFAULT 0,
    provider_id     text,
    next_attempt_at timestamptz,                          -- queued rows also get one (crash recovery), sent/failed rows NULL
    accepted_at     timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS deliveries_due_idx ON deliveries (next_attempt_at) WHERE status IN ('queued', 'retry');
