# Landed-to-queryable latency report

> Draft by Claude from Jonathan's runs (2026-12-17).

## Target

A file landing in the feed folder must have its rows **queryable in PostgreSQL within 30 seconds**, shown on a real run.

## Method

- **Hardware / container:** the Spark container was pinned to **2.0 CPUs and 4.0 GiB** (read from Docker for every load-test step: `docker inspect`, NanoCpus / Memory). Windows laptop, Docker Desktop on WSL2, PostgreSQL 16 in its own container.
- **What was timed:** from the file's **modification time** (when the generator finished writing it, as Spark records it, to the millisecond) to the **commit** of the database transaction that made its rows queryable (`ingest_batches.committed_at`). Each batch reports its **oldest** file, so every figure is the worst case within its batch. Both clocks are the same machine's.
- **Landing folder:** two setups were measured.
  - **(A)** the Windows shared folder (bind mount, the compose default)
  - **(B)** a Docker volume (`LANDING_DIR=spark_landing`, from 22:35 on 17 Dec)

  In (B) the generator runs in its own short-lived container, so it doesn't use the Spark container's CPUs.
- **Runs:** each scenario was run once. Before every measured run the pipeline was reset (job stopped, folder emptied, checkpoint deleted, tables emptied), because the generator reuses event IDs on every run of a cohort. Batch 0 includes job start-up and is reported separately where it matters.
- **Figures reported:** median, 95th percentile (p95) and worst batch.
- **How to reproduce:** `runbook.md` sections 9–10 for single runs; `python work/load_test/run_load_test.py [--volume resourcesmodule5b_spark_landing] [--engine poll] --rates …` for the load test. Results: `work/load_test/results*.csv`. Job logs: `jobs/logs/`.

## Results

| Scenario | Landing | Batches | Median | p95 | Worst | Target met? | Source |
|---|---|---|---|---|---|---|---|
| Normal feed, 5 min (run 3), fresh folder | A: Windows | 58 | 5.8 s | 7.3 s | 23.1 s (batch 0 = start-up; all others ≤ ~8 s) | **Yes** | `run_04.log`, `truth/dev/run03.json` |
| Normal feed, 6 min, job paused ~2 min (alert demo) | A: Windows | 50 | — | — | 124.5 s (the paused batch) | No during the pause (by design); yes otherwise | `run_05.log`, `alert.log` |
| Normal feed **with 3,000 files already in the folder** (≈ 2.5 h of today's feed) | A: Windows | — | — | — | 246 s; **every cycle ≥ 25 s listing alone** | **No** | `folder_3000.log` |
| Normal feed **with 3,000 files already in the folder** | **B: volume** | 36 live | **4.1 s** | **5.2 s** | **5.3 s** | **Yes** | `volume_3000.log`, `truth/dev/run06.json` |

Load test (Windows folder, 3 min per step, generator achieved every asked rate):

| Asked events/s | What it represents | Spark: median / p95 / worst | Batches > 30 s |
|---|---|---|---|
| 26 | today | 5.8 / 7.0 / 9.4 s | 0 |
| 80 | tripled | 7.1 / 8.5 / 8.5 s | 0 |
| 160 | tripled + flash sale | 8.8 / 11.5 / 11.9 s | 0 |
| 320 | 12× today | 11.8 / 25.2 / 26.8 s | 0 |
| 640 | 25× today | 27.6 / **48.3** / 51.9 s | 6, **broke** |

Load test on the **Docker volume** (the runbook configuration; 3 min per step; generator in its own container; achieved = asked at every step; rows read = answer key at every step), from `results_volume.csv`:

| Asked events/s | What it represents | Spark: median / p95 / worst | Batches > 30 s | Catch-up after feed stops |
|---|---|---|---|---|
| 26 | today | 4.1 / 5.3 / 6.7 s | 0 | 0.2 s |
| 160 | tripled + flash sale | 5.3 / 5.9 / 6.3 s | 0 | 3.5 s |
| 640 | 25× today | 6.3 / 6.6 / 7.5 s | 0 | 6.7 s |
| 1,280 | 50× today | 8.5 / 8.8 / 9.0 s | 0 | 6.7 s |
| 2,560 | 100× today | 7.7 / **59.3** / 66.4 s | 4, **broke** | 23.4 s |

**Breaking point (Spark, volume): between 1,280 and 2,560 events/s.** The plain-Python design breaks at the same point (ADR-004).

## Before / after: where the landing folder lives

| Measure | Windows shared folder | Docker volume | Change |
|---|---|---|---|
| Time for Spark to list ~3,000 files | 25.0–30.8 s, on every check | under 2 s (Spark logs no warning below 2 s) | at least 12× faster |
| Reading a 3,000-file backlog | 218.8 s | 95.5 s | −56% |
| Normal feed with 3,000 files present: worst landed → queryable | 246 s | 5.3 s | target met |
| Listing cost per file | ≈ 10 ms (271 files 2.7 s … 1,431 files 14.3 s) | not measurable from Spark's warnings | — |

## Did 30 seconds hold?

- **At today's volume on a fresh folder: yes** (p95 7.3 s).
- **On the compose default (Windows shared folder) over a normal day: no.** Listing cost grows by about 10 ms for every file in the folder, and the folder gains about 1,200 files an hour, so the target breaks after roughly 2½ hours of ordinary running. The short test runs hid this. The 3,000-file test confirmed it.
- **With the landing folder in a Docker volume: yes**, including with 3,000 files present (p95 5.2 s). This is the configuration in `runbook.md`.
- **At tripled volume plus a flash sale (160 events/s): yes.** p95 5.9 s on the volume (11.5 s on the Windows folder). The target holds up to 1,280 events/s on the volume, about 8× that peak.

## Caveats

- **One run per scenario.** No repeats, so run-to-run noise isn't measured. In 05A, the same machine varied by up to about 2× between quiet runs.
- **Generator on the same machine.** In setup (A) it ran on the laptop, in (B) in its own container. Either way it shares the machine with the pipeline, even though not the Spark container's CPU quota.
- **Folder size beyond 3,000 files hasn't been measured on the volume.** A week is about 200,000 files (runbook, housekeeping follow-up).
- **The 2% of files the generator copies into place** (rather than renaming) could in principle be read half-written. It wasn't observed: rows read equalled the answer key in every Spark run.
- **The first batch after a start includes start-up** (about 10–20 s) and any backlog.
- **A false "stale" alarm at the end of the alert demo** came from comparing timestamps at different precisions (ms vs µs). It was fixed and confirmed (`alert_02.log`: 10 checks, 0 files waiting).
