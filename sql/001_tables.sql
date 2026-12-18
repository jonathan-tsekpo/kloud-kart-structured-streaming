-- 001_tables.sql - every table the 5B streaming job writes (PostgreSQL 16).
-- DRAFT for review (Claude, 2026-12-17) from Jonathan's decisions:
--   duplicates ranked #1; dedup on event_id; same id + different content
--   -> keep the FIRST, quarantine the later copy (option A).
-- Safe to re-run: every statement is IF NOT EXISTS.

-- 1. Raw events: one row per event_id, cleaned and typed.
--    The primary key is what makes re-uploads harmless: a second copy of an
--    event_id is refused by the database, whatever file it came in.
CREATE TABLE IF NOT EXISTS shopper_events (
    event_id        text        PRIMARY KEY,
    event_time      timestamptz NOT NULL,          -- parsed from 5 formats, UTC
    event_type      text        NOT NULL CHECK (event_type IN ('view','add_to_cart','purchase')),
    event_type_raw  text        NOT NULL,          -- as written, e.g. 'checkout'
    session_id      text,                          -- blank in the feed -> NULL
    customer_id     text,                          -- NULL = guest shopper
    product_id      integer     NOT NULL,
    category        text        NOT NULL,
    quantity        integer     NOT NULL CHECK (quantity > 0),
    unit_price_ghs  numeric(12,2) NOT NULL CHECK (unit_price_ghs >= 0),  -- GHp / 100
    currency_raw    text        NOT NULL,          -- 'GHS' or 'GHp', kept for audit
    device          text,
    city            text,
    source_file     text        NOT NULL,          -- which landed file it came in
    file_landed_at  timestamptz NOT NULL,          -- file modification time
    batch_id        bigint      NOT NULL,          -- Spark micro-batch that wrote it
    ingested_at     timestamptz NOT NULL DEFAULT now()   -- "queryable from" time
);
CREATE INDEX IF NOT EXISTS shopper_events_time_idx ON shopper_events (event_time);

-- 2. Quarantine: rows kept out of the numbers, never silently dropped.
--    reason examples: short_row, bad_event_time, bad_price, bad_quantity,
--    unknown_product, event_id_conflict (same id, different content).
CREATE TABLE IF NOT EXISTS shopper_events_quarantine (
    id              bigserial   PRIMARY KEY,
    reason          text        NOT NULL,
    event_id        text,
    raw_fields      text        NOT NULL,          -- the row as it arrived
    source_file     text        NOT NULL,
    file_landed_at  timestamptz,
    batch_id        bigint      NOT NULL,
    ingested_at     timestamptz NOT NULL DEFAULT now(),
    -- a crashed-and-retried batch must not quarantine the same row twice
    UNIQUE (source_file, raw_fields, reason)
);

-- 3. Scoreboard: views / cart adds / purchases per category per minute
--    (event time). Counts are added ONLY from rows that were newly inserted
--    into shopper_events in the same transaction, so a re-upload or a
--    retried batch adds nothing.
CREATE TABLE IF NOT EXISTS category_scoreboard (
    minute_start    timestamptz NOT NULL,
    category        text        NOT NULL,
    views           bigint      NOT NULL DEFAULT 0,
    cart_adds       bigint      NOT NULL DEFAULT 0,
    purchases       bigint      NOT NULL DEFAULT 0,
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (minute_start, category)
);

-- 4. Batch log: one row per micro-batch. Feeds the latency report and the
--    freshness alert (landed -> queryable), and the reconciliation.
CREATE TABLE IF NOT EXISTS ingest_batches (
    batch_id            bigint      PRIMARY KEY,
    started_at          timestamptz NOT NULL,
    committed_at        timestamptz NOT NULL,
    files               integer     NOT NULL,
    rows_read           integer     NOT NULL,
    rows_inserted       integer     NOT NULL,
    rows_duplicate      integer     NOT NULL,     -- refused by the primary key
    rows_quarantined    integer     NOT NULL,
    oldest_file_landed  timestamptz,              -- worst-case freshness
    newest_file_landed  timestamptz
);
