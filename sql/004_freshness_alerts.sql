-- 004_freshness_alerts.sql - record of every alert the freshness checker
-- sends, so the post-mortem timeline comes from the database, not memory.
CREATE TABLE IF NOT EXISTS freshness_alerts (
    id              bigserial   PRIMARY KEY,
    sent_at         timestamptz NOT NULL DEFAULT now(),
    kind            text        NOT NULL CHECK (kind IN ('stale','reminder','recovered')),
    oldest_wait_s   numeric(10,1),        -- how long the oldest waiting file had waited
    waiting_files   integer,
    stale_since     timestamptz,
    detail          text
);
