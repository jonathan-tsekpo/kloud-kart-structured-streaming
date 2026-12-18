# Improvement beyond the brief: a live "carts not turning into purchases" flag per category

> Built by Claude from Jonathan's choice (18 Dec, 05:41). Jonathan to run, check and own.

## The problem it solves

Nana's reason for funding this work is last month's phone-accessories flash sale. Shoppers kept adding to their carts without checking out, a clear sign the discount wasn't enough, and **nobody saw it in time to act**.

The brief's scoreboard fixes the *lateness*: views, cart adds and purchases per category, refreshed every few seconds. It doesn't fix the *seeing*. During a two-hour sale, somebody would still have to compare cart adds with purchases for every category, minute by minute, and decide whether the latest figure is worse than normal. Under sale-day pressure, that's exactly the step that gets missed.

## What I built

A query in the analytics database (`sql/005_cart_gap.sql`) that turns the scoreboard into one line per category, and a flag:

```
SELECT * FROM cart_gap_live;     -- last 15 minutes vs earlier the same day
SELECT * FROM cart_gap(5);       -- or any window, e.g. the last 5 minutes
```

| Column | Meaning |
|---|---|
| `cart_adds_now`, `purchases_now` | in the last 15 minutes |
| `buys_per_100_carts_now` | purchases for every 100 cart adds, now |
| `buys_per_100_carts_earlier` | the same, earlier today: the category's own normal |
| `change_pct` | how much worse (or better) it is now |
| `noise_score_z` | how unusual the fall is compared with ordinary ups and downs (below −1.645 means a fall that size would happen by chance only about 1 time in 20) |
| `flag` | **`CHECK: carts not turning into purchases`** when purchases per 100 cart adds have fallen by **at least 20%** against earlier today **and** the fall is **larger than chance would explain**; "too few to judge" when a category is too quiet |

**Design choices, each tested:**

- **The flag rule was rebuilt twice, each time because a test showed it failing:**

  | Version | Rule | What the test showed |
  |---|---|---|
  | v1 | share of cart adds not bought, +15 points | Normally about 80 of 100 cart adds aren't bought, so the share has little room to move. 60 extra unbought phone carts moved it only 8.5 points (78.8% → 87.3%): **missed** |
  | v2 | purchases per 100 cart adds, fall of 30% | My test data: −40%, flagged. **Jonathan's data** (this morning's drill): the same 60 carts gave −29%, **missed**, while Appliances fell −25% purely by chance over 2 minutes, **almost a false alarm**. A fixed percentage can't tell a real fall from a small-sample wobble |
  | **v3** | fall of ≥ 20% **and** larger than chance (z ≤ −1.645) | Flags both fake drops (z −2.49 and −1.99). Leaves the chance −25% Appliances dip alone (z −1.48) |

  The chance test scales with how many cart adds there are. Over the real 15-minute window, with roughly 7× more cart adds than the 2-minute demo, a genuine drop stands out more clearly, and ordinary wobbles stay small.
- **Compared with the same category earlier the same day,** not a fixed number. Appliances normally convert at about 30 per 100 and Fashion at about 15 (test data), so one fixed threshold would be wrong for most categories.
- **It reads only the scoreboard,** never the raw events. It inherits the scoreboard's duplicate safety (a re-sent afternoon can't fake a drop) and costs milliseconds, so it can be refreshed every minute during a sale.
- **"Now" is the newest minute on the scoreboard,** not the clock. The same query works on a live feed and on a replayed or test feed.

**Demonstration** (`sql/demo_cart_gap.sql`). It changes no real data: everything runs inside a transaction that's rolled back. The last 2 minutes are compared with earlier the same day. Then 60 extra phone-accessory cart adds with no purchases are added to the newest minute, the pattern Nana saw.

| Data | Phones and Accessories, real | With 60 unbought phone carts added | Other categories, real |
|---|---|---|---|
| Claude's test data (v3) | 22.0 vs 21.2 per 100 (+4%), normal | **12.7 vs 21.2 (−40%, z −2.49): CHECK** | −13% to +6%, normal |
| Jonathan's drill data (v2 run, 07:47; output since overwritten, figures in `claude/lab-5b-log.md`) | 24.1 vs 21.8 (+11%), normal | 15.5 vs 21.8 (−29%, z −1.99): missed by v2 | Appliances −25% (z −1.48); others up |
| **Jonathan's drill data (v3, 07:50, `work/improvement_demo.txt`)** | 24.1 vs 21.8 (+11%, z 0.58), normal | **15.5 vs 21.8 (−29%, z −1.97): CHECK** | Appliances −25% (z −1.47), Groceries +39%, Fashion +49%: all normal |

The rollback left the scoreboard unchanged both times (577 and 1,191 cart adds).

## What it is worth to Nana

- **The signal she missed, as one line her analyst can glance at.** Instead of reading numbers and doing sums mid-sale, the analyst runs one query, or leaves it refreshing, and sees which category needs a decision.
- **Time to act inside the sale.** With a 15-minute window, a discount that isn't working shows up about 15 minutes into a two-hour sale. That leaves well over an hour and a half to change it, compared with "the next morning" last month.
- **Trustworthy when it matters.** It's built only on the duplicate-safe scoreboard, so a re-sent batch or a late file can't create a false alarm or hide a real one.
- **What it's worth in cedis** depends on the sale's margins and traffic, which I don't have. I can't put a money figure on it.

## What it cost

- **Time:** about 45 minutes, including two redesigns that testing forced (v1 too insensitive; v2 couldn't tell a real fall from chance on Jonathan's data).
- **Running cost:** one query over at most 1,440 scoreboard rows per category per day. Milliseconds, and no change to the pipeline, its guarantees or its speed.
- **Limits, stated plainly:**
  - It compares cart adds and purchases **in the same time window**, not for the same shopper. A shopper who adds to cart now and buys 20 minutes later counts in different windows.
  - The 20% / chance thresholds and the 15-minute window come from test data. Review them after the first real sale.
  - The chance test assumes each cart add is an independent try. Shoppers who add several items count more than once, so it's an approximation.
  - It flags but doesn't notify. Sending the flag through the existing alert email is the natural next step.
