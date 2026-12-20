-- 006_scoreboard_5min_device.sql - Drill 2 change: scoreboard per 5 minutes,
-- per category AND device (was: per minute, per category).
--
-- Creates the new table and (re)builds it, in one transaction, from
-- shopper_events, which hold every accepted event at its true event time,
-- including late ones. Safe to re-run at any time: TRUNCATE locks the table,
-- so a batch committing during the rebuild waits and is added after it.
-- The per-minute scoreboard (category_scoreboard) is kept and still written.

BEGIN;

CREATE TABLE IF NOT EXISTS category_device_scoreboard_5m (
    window_start    timestamptz NOT NULL,      -- 5-minute window, aligned to :00, :05, ...
    category        text        NOT NULL,
    device          text        NOT NULL,      -- 'unknown' when the feed left it blank
    views           bigint      NOT NULL DEFAULT 0,
    cart_adds       bigint      NOT NULL DEFAULT 0,
    purchases       bigint      NOT NULL DEFAULT 0,
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, category, device)
);

TRUNCATE category_device_scoreboard_5m;

INSERT INTO category_device_scoreboard_5m
       (window_start, category, device, views, cart_adds, purchases, updated_at)
-- date_bin needs an origin to count 5-minute steps from: midnight UTC, so windows start at :00, :05, :10 ...
SELECT date_bin('5 minutes', event_time, TIMESTAMPTZ '2000-01-01 00:00:00+00'),
       category, coalesce(device, 'unknown'),
       count(*) FILTER (WHERE event_type = 'view'),
       count(*) FILTER (WHERE event_type = 'add_to_cart'),
       count(*) FILTER (WHERE event_type = 'purchase'),
       now()
FROM shopper_events
GROUP BY 1, 2, 3;

COMMIT;
