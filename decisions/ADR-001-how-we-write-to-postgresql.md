# ADR-001: Write each micro-batch to PostgreSQL in one transaction, from foreachBatch, with COPY + INSERT … ON CONFLICT

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Jonathan Tsekpo
- **Drafted by:** Claude, from Jonathan's decisions and runs

## Context

PostgreSQL is Nana's analytics database and isn't changing. Each Spark micro-batch has to reach four tables:
- the stored events (`shopper_events`)
- the quarantine (`shopper_events_quarantine`)
- the per-category, per-minute scoreboard (`category_scoreboard`)
- the batch log that feeds the latency report and the alert (`ingest_batches`)

Spark only promises that a batch may run **more than once** after a crash. It doesn't promise **exactly once** at the database, so the way we write must make a second run harmless. Within one batch, the four tables must also never disagree: for example, a scoreboard counting events that aren't stored.

## Decision

In `foreachBatch`, collect the batch onto the driver, clean it in Python (`jobs/kk_clean.py`), and write it with `psycopg` in **one database transaction** (`jobs/kk_sink.py`):

1. If `ingest_batches` already has this `batch_id`, skip the batch: it's a retry of a committed batch.
2. `COPY` the clean rows into a temporary table, the fastest bulk path in PostgreSQL.
3. `INSERT … ON CONFLICT (event_id) DO NOTHING RETURNING` into `shopper_events`, and in the **same statement** add the returned (newly stored) rows to the scoreboard.
4. Write quarantine rows (unique per row and reason) and the batch log row.
5. `COMMIT`. Until this point nothing is visible. After it, everything is.

Connection details come from the `PG*` environment variables that Docker Compose passes in from `.env`. No password appears in code, config or reports.

## Alternatives considered

### Alternative A: Spark's built-in JDBC writer (`df.write.jdbc(..., mode="append")`)

- **How it would work:** each partition appends its rows over its own connection.
- **Why it is attractive:** no extra library, and it runs in parallel.
- **Why rejected:**
  - It can only append, so it can't express `ON CONFLICT DO NOTHING`. A re-uploaded or retried batch would be stored twice.
  - Each partition commits on its own, so a crash halfway leaves half a batch stored.
  - It can't update the scoreboard from "only the rows that were new".

### Alternative B: JDBC into a staging table, then a separate merge step

- **How it would work:** append to a staging table, then run `INSERT … SELECT … ON CONFLICT` and clear staging.
- **Why it is attractive:** it uses the built-in writer and still removes duplicates.
- **Why rejected:** two commits instead of one. A crash between them leaves rows in staging, and a retry appends them again. Making that safe needs batch IDs in staging plus clean-up logic, which is more code for the same guarantee.

### Alternative C: one `INSERT` per row

- **Why rejected:** correct, but one round trip per row. At the 640/s load-test step that's about 110 files and roughly 9,000 rows per batch. `COPY` into a temporary table sends the batch in one stream.

## Consequences

- **What this buys:**
  - A batch is all-or-nothing.
  - A retried batch is skipped, and even without the skip the primary key refuses copies, so raw events and scoreboard counts can't double.
  - Verified on Jonathan's machine: the re-run of a never-committed batch 0 at 19:48 stored 4,629 events once. In Claude's local test, the same batch ID was sent twice and printed "already committed, skipping".
- **What this costs:**
  - Every batch passes through the driver, so Spark does no parallel work on the write. That's the main reason ADR-004 finds Spark unjustified at this volume.
  - A batch must fit in driver memory: the largest seen was about 9,000 rows (640/s step), far below the 2 GB driver.
- **What it costs the client if I am wrong:** if the batch-ID check ever skipped a batch that wasn't committed, those events would be missing. The reconciliation against the generator's answer key (rows read = rows written, every run) would show it.
- **What would make me revisit this:** batches too big for one machine's memory, or a move to a queue with per-partition parallel writers (stretch ADR).

## What this survives

- **A crash mid-batch (Drill 1):** yes. Nothing is visible before COMMIT, and the re-run inserts each event once.
- **A re-upload:** yes. 0 of 2,291 re-uploaded rows were stored (run 1 replay).
- **Tripling plus a flash sale:** yes on the write path (160/s, p95 11.5 s). The limit is elsewhere (ADR-004, latency report).
