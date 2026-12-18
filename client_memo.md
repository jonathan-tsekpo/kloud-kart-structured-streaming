# Memo to Nana

**From:** Jonathan Tsekpo
**Date:** 18 December 2026
**Subject:** Live shopper numbers: what works, what it costs, and the one re-upload answer you asked for

## What I found

Four problems in the shopper feed would have changed the numbers you match with Finance:

- **Re-sent data.** A re-sent afternoon, like last month's, counted 60 purchases twice: sales value **+52%**.
- **"Purchase" is written four ways.** Counting one spelling loses **half** of all purchases.
- **Some prices are in pesewas.** One such sale inflated a 3-minute window's sales by **13%**.
- **Times come in five formats; some arrive over an hour late.**

The system handles all of these: every row is counted once or set aside with a stated reason. Nothing is silently dropped.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Activity queryable within 30 seconds | **Yes.** About 5 s normally; under 30 s at 50× today's traffic | Measured 17–18 Dec, ordinary computer (2 processors, 4 GB) |
| Purchases that match Finance, nothing counted twice | **Yes**, with three small exceptions per run, listed below | Every test row traced from arrival to result |
| **Safe against a re-sent afternoon? Yes.** | Each action carries its own reference number; the database refuses a second copy, however late. The scoreboard counts only what was accepted, in the same step, so neither can double | A re-sent batch added 0 of 2,291 rows |
| Copes with late, out-of-order or repeated files | **Yes.** Late activity counts in the minute it happened, up to 48 hours | Tests with re-sends and late rows |
| Live per-category scoreboard | **Yes.** Updated every few seconds, in your analyst's database | Equals the stored activity exactly |
| Hear from the system when numbers go stale | **Yes.** An email within about 40 seconds, one at the start and one when it clears | Rehearsed crash: alerted at 40 s, nothing lost |

## What I recommend

1. **Keep incoming files on the fast storage I set up.** On the original setting, the system missed 30 seconds after about 2½ hours of an ordinary day.
2. **The system is bigger than you need.** A much simpler program did the same job as fast, on the same computer, with the same limit (about 50× today). The heavier engine pays off only near that limit or if the feed moves to a dedicated messaging service; I'd review this if traffic stays above 20× today. Checking the folder once a minute can't meet 30 seconds.
3. **Before the fashion sale,** make the system restart itself after a crash: in the rehearsal, 8 of 9 stale minutes were waiting for a person.
4. **When matching Finance,** treat a day as final 48 hours after it ends.

## What I could not stand behind

- **Three set-aside purchases per run:** zero or negative quantity (returns?), unreadable time, and a reused reference number with different details. Finance may count them differently.
- **About 10% of activity comes from Lagos.** Real cross-border trade or a location error? I need your answer.
- **Weeks of accumulated files and real sale-day traffic** weren't tested.
- **The failure drills** were rehearsed by me, not yet run by the course instructor.
