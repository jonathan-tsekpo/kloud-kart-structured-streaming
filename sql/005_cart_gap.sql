-- 005_cart_gap.sql - improvement beyond the brief: the live "added to cart
-- but not bought" signal per category, flagged when it gets worse.
-- Measured as purchases per 100 cart adds, now vs earlier the same day.
-- Flagged only when BOTH hold:
--   * it fell by at least min_drop_pct (default 20%) - big enough to matter
--   * the fall is larger than ordinary ups and downs would explain
--     (one-sided test, z <= -1.645, about a 1-in-20 chance of being noise)
-- History of this rule (each version failed a test, see improvement.md):
--   v1 share "not bought", +15 points: 60 unbought phone carts moved it 8.5
--   v2 fall of 30%: on Jonathan's data the same 60 carts gave -29% (missed)
--      while Appliances fell -25% by chance in 2 minutes (nearly a false alarm)
--   v3 size AND noise test: flags both fakes (z -1.99, -2.49), not Appliances (z -1.48)
-- Reads only category_scoreboard (small, already duplicate-safe), so it is
-- cheap enough to refresh every minute during a sale. Safe to re-run.
--
--   SELECT * FROM cart_gap_live;              -- last 15 min vs earlier today
--   SELECT * FROM cart_gap(5);                -- last 5 min vs earlier today
--
-- "Now" is the newest minute on the scoreboard, so the same query works on
-- a live feed and on a replayed or test feed.
-- DRAFT (Claude, 2026-12-18) for Jonathan to test and explain.

DROP VIEW IF EXISTS cart_gap_live;
DROP FUNCTION IF EXISTS cart_gap(int, int, numeric);
DROP FUNCTION IF EXISTS cart_gap(int, int, numeric, numeric);

CREATE OR REPLACE FUNCTION cart_gap(
    window_minutes int     DEFAULT 15,   -- how far back "right now" looks
    min_cart_adds  int     DEFAULT 20,   -- ignore categories too quiet to judge
    min_drop_pct   numeric DEFAULT 20,   -- the fall must be at least this share...
    z_limit        numeric DEFAULT -1.645 -- ...and larger than chance (one-sided, ~95%)
) RETURNS TABLE (
    category              text,
    window_from           timestamptz,
    window_to             timestamptz,
    cart_adds_now         bigint,
    purchases_now         bigint,
    buys_per_100_carts_now     numeric,
    cart_adds_earlier     bigint,
    purchases_earlier     bigint,
    buys_per_100_carts_earlier numeric,
    change_pct            numeric,
    noise_score_z         numeric,
    flag                  text
) LANGUAGE sql STABLE AS $$
WITH anchor AS (
    SELECT max(minute_start) + interval '1 minute' AS t_to FROM category_scoreboard
), bounds AS (
    SELECT t_to,
           t_to - make_interval(mins => window_minutes) AS t_from,
           date_trunc('day', t_to - interval '1 minute') AS day_start
    FROM anchor
), agg AS (
    SELECT s.category,
           sum(s.cart_adds) FILTER (WHERE s.minute_start >= b.t_from)                          AS c_now,
           sum(s.purchases) FILTER (WHERE s.minute_start >= b.t_from)                          AS p_now,
           sum(s.cart_adds) FILTER (WHERE s.minute_start < b.t_from
                                      AND s.minute_start >= b.day_start)            AS c_before,
           sum(s.purchases) FILTER (WHERE s.minute_start < b.t_from
                                      AND s.minute_start >= b.day_start)            AS p_before,
           min(b.t_from) AS t_from, min(b.t_to) AS t_to
    FROM category_scoreboard s CROSS JOIN bounds b
    WHERE s.minute_start >= b.day_start AND s.minute_start < b.t_to
    GROUP BY s.category
), pct AS (
    SELECT *,
           CASE WHEN c_now    > 0 THEN round(100.0 * p_now    / c_now, 1)    END AS r_now,
           CASE WHEN c_before > 0 THEN round(100.0 * p_before / c_before, 1) END AS r_before,
           CASE WHEN c_now > 0 AND c_before > 0 AND p_before > 0 AND p_before < c_before
                THEN ((p_now::numeric / c_now) - (p_before::numeric / c_before))
                     / sqrt((p_before::numeric / c_before) * (1 - p_before::numeric / c_before) / c_now)
           END AS z
    FROM agg
)
SELECT category, t_from, t_to,
       coalesce(c_now, 0), coalesce(p_now, 0), r_now,
       coalesce(c_before, 0), coalesce(p_before, 0), r_before,
       CASE WHEN r_before > 0 THEN round(100 * (r_now - r_before) / r_before, 0) END,
       round(z, 2),
       CASE
         WHEN coalesce(c_now, 0) < min_cart_adds          THEN 'too few cart adds to judge'
         WHEN coalesce(c_before, 0) < min_cart_adds       THEN 'not enough earlier data today'
         WHEN r_now <= r_before * (1 - min_drop_pct / 100) AND z <= z_limit
                                                        THEN 'CHECK: carts not turning into purchases'
         ELSE 'normal'
       END
FROM pct
ORDER BY CASE WHEN r_before > 0 THEN (r_now - r_before) / r_before END NULLS LAST;
$$;

CREATE OR REPLACE VIEW cart_gap_live AS SELECT * FROM cart_gap();
