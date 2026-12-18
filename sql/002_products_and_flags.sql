-- 002_products_and_flags.sql - run after 001. Safe to re-run.
-- DRAFT (Claude, 2026-12-17) from Jonathan's decisions 19:27:
--   category comes from the PRODUCT, not the row (22 of 26 odd labels in
--   run01 named a different category); Postgres does dedup + counting.

-- Product catalogue. Seeded from run01: every correctly spelled row put each
-- of products 9001-9026 in exactly one category (My record, 4,708 rows).
-- Assumption to state in the report: in production this comes from the
-- shop's own product table, not from the feed.
CREATE TABLE IF NOT EXISTS products (
    product_id  integer PRIMARY KEY,
    category    text    NOT NULL
);
INSERT INTO products (product_id, category)
SELECT g, CASE WHEN g <= 9008 THEN 'Phones and Accessories'
               WHEN g <= 9014 THEN 'Appliances'
               WHEN g <= 9020 THEN 'Fashion'
               ELSE 'Groceries' END
FROM generate_series(9001, 9026) AS g
ON CONFLICT (product_id) DO NOTHING;

-- A purchase with a missing or unknown product, or an unreadable price, is
-- still a purchase: Finance counts it. Keep it, flag it, don't quarantine it.
ALTER TABLE shopper_events ALTER COLUMN product_id     DROP NOT NULL;
ALTER TABLE shopper_events ALTER COLUMN unit_price_ghs DROP NOT NULL;
ALTER TABLE shopper_events ADD COLUMN IF NOT EXISTS category_source text;   -- 'product' | 'row_label'
-- data_issues, e.g. 'unknown_product;price_unreadable'
ALTER TABLE shopper_events ADD COLUMN IF NOT EXISTS data_issues     text;
-- fingerprint of the row as it arrived: tells a harmless copy (same
-- fingerprint) from an event_id conflict (same id, different content)
ALTER TABLE shopper_events ADD COLUMN IF NOT EXISTS raw_fingerprint text NOT NULL DEFAULT '';

-- Quarantine: a re-uploaded file carries the same bad rows under a new file
-- name. Key the quarantine on the row itself so a re-upload adds nothing.
ALTER TABLE shopper_events_quarantine
    DROP CONSTRAINT IF EXISTS shopper_events_quarantine_source_file_raw_fields_reason_key;
CREATE UNIQUE INDEX IF NOT EXISTS shopper_events_quarantine_row_reason_uq
    ON shopper_events_quarantine (md5(raw_fields), reason);
