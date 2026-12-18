# ADR-004: Is Spark justified at this volume? No — a single Python process does the same job with the same limit

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Jonathan Tsekpo (verdict chosen 23:25)
- **Drafted by:** Claude, from Jonathan's runs (`work/load_test/results*.csv`) and decisions

## Context

Nana asked, fairly, whether Kloud Kart has "big data". The brief asks for a verdict argued from measurements, not reputation. It should cover what a simpler design would need today and at tripled volume, what Spark buys and costs, and the volume at which the answer flips.

To make the comparison fair, the two designs differ **only in how new files are found and grouped into batches**:

- **Spark design** (`jobs/stream_events.py`): Spark Structured Streaming checks the folder every 5 s and keeps its record of files already read in its checkpoint.
- **Simple design** (`jobs/poll_events.py`, about 70 lines): one Python process lists the folder every 5 s and keeps its record of files already read in a database table, written in the same transaction as the events.
- **Shared by both:** the same cleaning (`jobs/kk_clean.py`) and the same exactly-once database transaction (`jobs/kk_sink.py`). On the same input (run 1 plus its re-upload), both stored the identical 4,629 events and 125 purchases.

**How it was measured** (`work/load_test/run_load_test.py`):

- Both designs ran inside the **same container, pinned to 2.0 CPUs and 4.0 GiB**, read from Docker at every step.
- The landing folder was a **Docker volume**. The generator ran in its own short-lived container, outside Spark's CPU quota.
- Each step lasted 3 minutes at a fixed asked-for rate.
- Everything was reset before every step, because the generator reuses event IDs on each run.
- "Landed → queryable" runs from the file's modification time to the commit that made its rows queryable, for the oldest file in each batch.

**What the normal feed delivers:** 26 events/s (4,718 rows in 3 min, run 1; 7,896 rows in 5 min, run 3).

## Decision

**Spark is not justified at Kloud Kart's volume.** On the same 2 CPUs and 4 GiB, a single Python process matched the Spark job at every measured rate (it was 0.4–1.0 s faster at the median). Both held the 30-second target up to **1,280 events/s**, about 50× today and 8× the tripled-plus-flash-sale peak, and both broke at **2,560 events/s**.

Spark buys no speed and no capacity here. What it does buy is operational: tested file tracking and checkpoints, and an easier move to a message queue. The Spark job is delivered because the brief requires it. The recommendation to Nana is that the simpler design is enough, and that Spark becomes worth its cost only at the flip points below.

## Results (Docker volume, the configuration in `runbook.md`)

| Events/s asked (achieved) | Represents | Spark: median / p95 / worst (s) | Poller: median / p95 / worst (s) |
|---|---|---|---|
| 26 (26) | today | 4.1 / 5.3 / 6.7 | 3.7 / 4.9 / 5.0 |
| 160 (160) | tripled + flash sale | 5.3 / 5.9 / 6.3 | 4.8 / 5.1 / 5.1 |
| 640 (640) | 25× today | 6.3 / 6.6 / 7.5 | 5.6 / 5.7 / 7.0 |
| 1,280 (1,280) | 50× today | 8.5 / 8.8 / 9.0 | 7.6 / 7.8 / 7.9 |
| 2,560 (2,560) | 100× today | 7.7 / **59.3** / 66.4 — **broke** (4 batches > 30 s) | 5.5 / **53.4** / 62.9 — **broke** (2 batches > 30 s) |

Rows read equalled the generator's answer key at every step, for both designs. The generator achieved every asked-for rate, so the limit is the pipelines', not the test tool's. The 5,120 step wasn't run, because each test stops at its first broken step.

### An earlier comparison that was wrong, and why

On the Windows shared folder (the compose default), Spark broke at **640/s** and the poller held to 1,280/s, which looked like a 4× advantage for the simple design (`results.csv`, `results_poll.csv`). That was an artefact of the folder, not of Spark. Spark's own warnings showed that listing that folder cost about 10 ms per file on every check (1,431 files took 14.3 s). The load test grew the folder and the rate together. On the volume the gap disappeared. This ADR uses only the volume figures. The Windows figures are kept in `latency_report.md` as the reason the landing folder must be a volume.

## Alternatives considered

### Alternative A: Spark Structured Streaming (the delivered job)

- **How it would work:** Spark finds new files, records them in its checkpoint and hands each batch to the shared writer.
- **Why it is attractive:**
  - File tracking comes tested, not hand-written. It was exact in every Spark run, on both folders.
  - Checkpoints, restarts and a monitoring page (Spark UI, port 4040) come built in.
  - Moving to a message queue is a change of source in the same job, with the queue position kept in the checkpoint.
  - It can spread work over several machines if the work ever needs it.
- **Why rejected (as the production recommendation at this volume):**
  - No measured gain: it was 0.4–1.0 s slower at the median and had the same breaking point.
  - Duplicate safety needs one database transaction per batch, so every batch is gathered onto one process anyway. Spark's parallelism goes unused.
  - It costs a Java runtime, about 10–20 s of start-up before the first batch, more memory than a single Python process (not measured), and more for whoever is on call to understand.

### Alternative B: one Python process listing the folder every 5 s (recommended)

- **How it would work:** as described in Context: about 70 lines (`jobs/poll_events.py`) plus one table (`sql/003_processed_files.sql`).
- **Why it is attractive:** the same freshness and the same limit as Spark on the same machine, with no Java runtime and one process to restart. Duplicate safety is the same proof as the Spark job's.
- **Why it could be wrong:**
  - Its file tracking is our own code. On the Windows folder it read slightly more rows than were written (+74 to +424 per step, all recognised as copies, nothing counted twice). On the volume, with "read each listed file once" in place, rows read equalled the answer key at every step.
  - Moving to a queue would mean writing offset tracking ourselves.

### Alternative C: the developer's proposal, checking the folder every minute

- **Why rejected:** it fails the 30-second target by design. A file landing just after a check waits up to 60 s. No measurement needed.

### Alternative D: a message queue (Kafka) now

- **Why rejected (for now):** it solves delivery and ordering problems Kloud Kart doesn't have at 26 events/s, and adds a broker to run. The stretch ADR covers when the swap is worth it.

## Consequences

- **What this buys:**
  - The freshness target holds with large headroom on ordinary hardware: 1,280/s is 49× today and 8× the expected peak in a year.
  - Nana pays for nothing she doesn't use.
- **What this costs:**
  - The file tracking Spark gives for free becomes our code to maintain.
  - A later move to a queue needs offset handling built and tested.
  - While both implementations exist, they must keep sharing the cleaning and writing code.
- **What it costs the client if I am wrong:**
  - If growth is far faster than "triple within a year", both designs hit the same limit at around 1,280–2,560 events/s. Freshness degrades, but no count is lost or doubled.
  - Moving back to the delivered Spark job is a different start command on the same tables: about a day of testing, not a rebuild.
- **The volume at which the answer flips:**
  1. **Above about 1,280–2,560 events/s (≈ 50–100× today, 8–16× tripled + flash sale).** One writer per batch can't keep up within 30 s. Both designs fail there, and the fix is to write in parallel, which is where Spark's ability to spread work across machines starts to pay. Inference: both broke at the same rate while sharing only the writer, so the shared writer is the likely limit. Not measured directly.
  2. **When the folder is replaced by a message queue.** Built-in offset tracking is then worth Spark's overhead.
  3. **When processing grows beyond clean-and-count**, e.g. joins or aggregations over large history.
- **What would make me revisit this:**
  - Sustained traffic above about 500 events/s, 40% of the measured limit.
  - A decision to move to a queue.
  - A requirement for heavier processing.
- **Not measured (fair-hearing caveats):**
  - One run per step, so no repeats.
  - Spark settings beyond the defaults (trigger interval, files per batch) weren't tried.
  - Memory use per design wasn't recorded.
  - The generator shares the machine, though not Spark's CPU quota.
  - The landing folder beyond about 5,700 files (the 2,560 step) wasn't measured on the volume.

## What this survives

- **Tripling plus a flash sale (160/s):** yes, both designs (p95 5.9 s Spark, 5.1 s poller).
- **A whole-afternoon re-upload:** yes, both. The same writer refuses copies by event ID (run 1 replay: 0 of 2,291 rows stored).
- **A swap to a queue:** the Spark job needs only a new source. The poller would need offset handling written and tested. This is the strongest argument for Spark, and it's flip point 2.
