# ADR-002: Raw events and scoreboard counts are duplicate-safe because the database, not the file, decides what is new

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Jonathan Tsekpo
- **Drafted by:** Claude, from Jonathan's decisions (19:18, 19:20, 19:27) and runs

## Context

Nana fears double-counting more than slowness. The feed duplicates in three ways (`data_findings.md`, F-01):

- **(a) Re-uploads:** whole files sent again **under new names**. The re-upload of run 1 sent 30 files and 2,291 rows, containing 60 purchases already counted. Counted naively, purchase value rose by +52%.
- **(b) Identical rows inside a file:** 25 in run 1.
- **(c) An old event ID reused with different content:** 12 in run 1.

Spark's checkpoint remembers **file names** it has read. Re-uploaded files have new names, so Spark reads them again. The checkpoint can't protect against this.

## Decision

1. **Raw events:** `event_id` is the primary key of `shopper_events`. A second copy is refused, whatever file it arrives in and however late.
2. **Same ID, different content (c):** keep the **first** version and quarantine the later one as `event_id_conflict`. A fingerprint of the original row (`raw_fingerprint`) tells a harmless copy from a conflict. (Jonathan, 19:20, option A.)
3. **Scoreboard:** counts are added **only from the rows the insert actually stored** (`RETURNING`), in the **same transaction** as the insert. A refused copy can't reach the scoreboard.
4. **Retries:** a batch whose `batch_id` is already logged is skipped. The primary key still protects us if that check were ever bypassed.
5. **Quarantine:** unique on (row content, reason), so a re-upload doesn't quarantine the same bad row twice.

**Nana's yes-or-no answer: yes.** A re-upload of any size, at any delay, can't change either the stored events or the scoreboard. The reason: each event is identified by its own ID, the database refuses a second copy, and the scoreboard only counts what the database accepted, in the same all-or-nothing step.

## Evidence

| Test | Raw events stored | Scoreboard | Source |
|---|---|---|---|
| Run 1 + its re-upload, one batch (Jonathan's machine) | 4,629 (7,009 read = 4,629 + 2,285 copies + 95 quarantined) | — | `jobs/logs/run_03.log` |
| Run 1, then re-upload as a later batch, then the same batch ID again, then the re-upload again (Claude, local PostgreSQL) | 4,629; re-upload stored 0 both times; retry skipped | 125 purchases = 125 stored purchases; scoreboard total 4,629 = stored | log, 19:45 |
| Same, real Spark 4.1.3 local mode | 4,629 | 125 = 125 | log, 19:45 |
| Run 2 (new run of the same cohort, which reuses run 1's IDs with new times) | 4,651 refused as conflicts, not counted twice | — | `jobs/logs/run_03.log` |

## Alternatives considered

### Alternative A: let Spark remove duplicates (`dropDuplicatesWithinWatermark` on `event_id`)

- **How it would work:** Spark keeps the IDs it has seen for as long as the watermark allows, in its checkpoint state.
- **Why it is attractive:** it's the textbook streaming answer and keeps the database simpler.
- **Why rejected (Jonathan, 19:27):**
  - Spark forgets IDs once the watermark passes. A re-upload arriving later than that (the brief's case is a whole afternoon) would be counted again.
  - Losing the checkpoint loses the memory.
  - The database write still needs protecting against retries, so the database-side safeguards would be needed anyway.

### Alternative B: skip files already seen, by name or by checksum

- **Why rejected:** names change on re-upload. A file checksum would catch byte-identical re-uploads, but not copies inside a file (b) or reused IDs (c), and not a re-upload split differently across files.

### Alternative C: compute the scoreboard as a database view over `shopper_events`

- **How it would work:** `SELECT minute, category, count(*) … GROUP BY` whenever it's read.
- **Why it is attractive:** duplicate-safe by construction, and nothing to keep in step.
- **Why rejected:** the brief asks for a live scoreboard table queryable from the analyst's database. The view's cost grows with the day's history on every read. Kept as the **rebuild query** for Drill 2 and as the reconciliation check.

### Alternative D: keep the latest version of a reused ID

- **Why rejected (Jonathan, 19:20):** nothing in the feed marks a row as a correction (unlike 05A's `exported_at`). The scoreboard would have to subtract the old count and add the new one, which is much harder to prove duplicate-safe.

## Consequences

- **What this buys:** one rule (the ID decides) covers all three kinds of duplication, for raw events and the scoreboard, regardless of how late a copy arrives or whether the checkpoint survives.
- **What this costs:**
  - Every stored event ID is kept forever in the primary-key index: about 2.2 million a day at 26 events/s. That's fine for PostgreSQL. Old rows would need archiving after months.
  - One extra query per batch to tell conflicts from copies.
- **What it costs the client if I am wrong:** if a reused ID's later version was the true one, one event per conflict is wrong (22 in a 5-minute run, about 0.3% of rows). They're all in quarantine with the original line, so they can be reviewed.
- **What would make me revisit this:** a feed that sends deliberate corrections (a version or timestamp column), or IDs that aren't unique across days.

## What this survives

- **Whole-afternoon re-upload:** yes, measured.
- **Job killed mid-batch:** yes (ADR-001). The drill reconciliation will show it.
- **Checkpoint lost or deleted:** raw events and scoreboard stay correct, because duplicate memory lives in the database. Files would be read again but refused, which is slow but correct.
- **Swap to a queue:** unchanged. The rule depends on the event ID, not on where the event came from.
