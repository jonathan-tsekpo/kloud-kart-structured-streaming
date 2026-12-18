# ADR-003: Accept late events for 48 hours and count them in the minute they happened

- **Status:** Accepted (48-hour limit proposed by Claude; Jonathan to confirm)
- **Date:** 2026-12-17
- **Decision owner:** Jonathan Tsekpo
- **Drafted by:** Claude, from Jonathan's decisions and runs

## Context

Events arrive later than they happened. In run 1, compared with their file's time:

| How late | Rows |
|---|---|
| Within 30 s | 4,455 |
| 30 s to 2 min | 62 |
| 2 to 60 min | 147 |
| More than 1 hour | 23, the worst about 30 hours |

Finance compares purchases **by day**, so a late purchase has to land on the day it happened. The scoreboard is per minute of **event time**.

Because duplicates and counting are handled in PostgreSQL (ADR-002), Spark holds no running totals. So there's no Spark watermark forcing a cut-off for memory reasons. The limit is a business rule.

## Decision

- An event is accepted if its time is **no more than 48 hours** before its file landed, and **no more than 5 minutes** after. Otherwise it's quarantined as `too_late` or `future_event_time`.
- An accepted late event is stored and added to the scoreboard **in the minute it happened**. A past minute's counts can rise when its stragglers arrive, and `updated_at` shows when that happened.
- A day's scoreboard figures are **final 48 hours after the day ends**. Before then they can still grow.

## Why 48 hours

- The latest event seen was about 30 hours late (run 1). 48 hours keeps every real late event seen, with margin.
- It still rejects broken clocks, such as `0000-00-00` or dates in other years, which a no-limit rule would place on nonsense days.
- 23 of 4,718 rows (0.5%) were more than an hour late. A short limit such as 1 hour would drop them and break the Finance match by day.

## Alternatives considered

### Alternative A: Spark event-time windows with a watermark (e.g. 10 minutes)

- **How it would work:** Spark counts per minute in its own state and finalises each minute once the watermark passes, dropping anything later.
- **Why it is attractive:** standard, bounded memory, and each minute is final quickly.
- **Why rejected:** with a 10-minute watermark it would drop every row more than 10 minutes late: up to 170 rows of run 1 (3.6%; the 2–60 min and > 1 h groups), including late purchases. A 48-hour watermark would keep two days of state in the checkpoint and still lose it all if the checkpoint were deleted.

### Alternative B: count by arrival minute (processing time)

- **Why rejected:** past minutes never change, but a purchase that happened at 23:59 and arrived at 00:01 lands on the wrong day for Finance.

### Alternative C: no limit at all

- **Why rejected:** obviously wrong times would create scoreboard rows for impossible days.

## Consequences

- **What this buys:** no real late event is lost, the Finance match by day holds, and the rule survives losing the checkpoint.
- **What this costs:**
  - Yesterday's scoreboard can still change today, so Nana's analyst must know a day is final only after 48 h.
  - Rows in `dd/mm/yyyy hh:mm` format carry no seconds and are rounded down to the minute.
- **What it costs the client if I am wrong:** an event more than 48 hours late is quarantined, not counted, so a day's total would be short by that many. The quarantine count by reason shows it, and none was seen.
- **What would make me revisit this:** Finance closing days sooner than 48 hours, or the feed sending older stragglers.

## What this survives

- **Re-upload:** yes. A re-uploaded old event is refused by its ID (ADR-002), not judged by age.
- **Drill 1 restart:** yes. There's no Spark state to lose.
- **Drill 2 (changed aggregation):** the scoreboard can be rebuilt for the whole day from `shopper_events`, because late events are stored with their true time.
