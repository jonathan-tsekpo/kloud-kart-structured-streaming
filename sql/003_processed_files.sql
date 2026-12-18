-- 003_processed_files.sql - only for the plain-Python poller (poll_events.py),
-- the "simpler design" measured for the "Is Spark justified?" ADR.
-- Spark keeps this list in its checkpoint; the poller keeps it here, written
-- in the same transaction as the events, so a crash can't lose or repeat a file.
CREATE TABLE IF NOT EXISTS processed_files (
    file_name   text        PRIMARY KEY,
    batch_id    bigint      NOT NULL,
    read_at     timestamptz NOT NULL DEFAULT now()
);
