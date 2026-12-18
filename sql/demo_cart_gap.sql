-- demo_cart_gap.sql - shows the flag firing WITHOUT changing any real data.
-- Everything runs inside a transaction that is rolled back at the end.
-- It adds 60 extra phone-accessory cart adds (and no purchases) to the
-- newest minute: the pattern Nana saw in last month's sale.
\echo '--- 1. as the data really is (last 2 minutes vs earlier today) ---'
SELECT category, cart_adds_now, purchases_now, buys_per_100_carts_now AS now_per_100,
       buys_per_100_carts_earlier AS earlier_per_100, change_pct, noise_score_z AS z, flag
FROM cart_gap(2);

BEGIN;
UPDATE category_scoreboard
   SET cart_adds = cart_adds + 60
 WHERE category = 'Phones and Accessories'
   AND minute_start = (SELECT max(minute_start) FROM category_scoreboard);
\echo '--- 2. same query, with 60 extra phone cart adds and no purchases in the newest minute ---'
SELECT category, cart_adds_now, purchases_now, buys_per_100_carts_now AS now_per_100,
       buys_per_100_carts_earlier AS earlier_per_100, change_pct, noise_score_z AS z, flag
FROM cart_gap(2);
ROLLBACK;
\echo '--- 3. rolled back: real data unchanged ---'
SELECT sum(cart_adds) AS cart_adds_total FROM category_scoreboard;
