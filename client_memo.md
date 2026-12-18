# Memo to Nana

**From:** Jonathan Tsekpo
**Date:** 18 December 2026
**Subject:** Live shopper numbers: what works, what it costs, and the one re-upload answer you asked for

## What I found

The shopper feed is messier than it looks, and four of its problems would have changed the numbers you match with Finance:

- **Re-sent data.** One re-sent afternoon, like last month's, would have counted 60 purchases twice and overstated sales value by **52%**.
- **"Purchase" is written four different ways.** Counting only one spelling loses **half** of all purchases.
- **Some prices are in pesewas, not cedis.** A single such sale inflated a 3-minute window's sales value by **13%**.
- **Times come in five formats, and some actions arrive more than an hour late.**

The system now handles all of these. Every incoming row is either counted once or set aside with a stated reason. Nothing is silently dropped.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Shopper activity queryable within 30 seconds | **Yes.** About 5 seconds normally, and still under 30 s at 50× today's traffic | Measured runs, 17–18 Dec, on an ordinary computer (2 processors, 4 GB) |
| A day's purchases that match Finance, nothing counted twice | **Yes**, with three small exceptions per test run, each set aside and listed (below) | Every test row traced from arrival to result |
| **Safe against a re-sent afternoon? Yes.** | Each shopper action carries its own reference number, and the database refuses a second copy of any number, however late it comes. The scoreboard only counts what the database accepted, in the same step, so neither the raw records nor the scoreboard can double | A re-sent batch added 0 of 2,291 rows |
| Copes with files arriving late, out of order or twice, without a call to anyone | **Yes.** Late activity is counted in the minute it happened, up to 48 hours late | Tests with re-sends and late rows |
| A live per-category scoreboard of views, cart adds and purchases | **Yes.** Updated every few seconds, in your analyst's database | Scoreboard equals the stored activity exactly |
| Hear from the system, not a shopper, when numbers go stale | **Yes.** An email within about 40 seconds, one when it starts and one when it clears; no flood during a sale | A rehearsed crash: alerted at 40 s, recovered with nothing lost |

## What I recommend

1. **Keep the incoming files on the fast storage I set up.** On the original setting, the system missed 30 seconds after about 2½ hours of an ordinary day. That's the most important finding of this work.
2. **The system is bigger than you need.** A much simpler program did the same job just as fast on the same computer, with the same limit (about 50× today). The heavier engine only pays off near that limit (about 1,300 actions a second; I'd review it if traffic stays above 500, about 20× today) or if the feed moves to a dedicated messaging service. Neither is in sight. Checking the folder once a minute, as suggested, can't meet 30 seconds.
3. **Before the fashion sale:** make the system restart itself after a crash. In the rehearsal, 8 of the 9 stale minutes were waiting for a person.
4. **When matching Finance,** treat a day as final 48 hours after it ends, because late activity can still arrive.

## What I could not stand behind

- **The three exceptions per run:** zero or negative quantities (returns?), unreadable times, and a reference number reused with different details. Each test run set aside 1 purchase of each kind. Finance may count them differently.
- **About 10% of activity comes from Lagos.** Is that real cross-border trade or a location error? I need your answer.
- **Behaviour over weeks of accumulated files**, and on real sale-day traffic, wasn't tested. The longest test held about 2½ hours' worth.
- **The two failure drills** were rehearsed by me, not yet run by the course instructor.
