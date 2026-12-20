# Kloud Kart — live shopper events (Module 5B)

A streaming pipeline that loads Kloud Kart's shopper-event feed (CSV files dropped into a folder every few seconds) into PostgreSQL within 30 seconds:

- **Duplicate-safe** against re-uploads and late files, for raw events and the live per-category scoreboard alike.
- **Messy rows** are quarantined with a reason, never silently dropped.
- **A freshness alert** emails the on-call inbox when data goes stale.

**Tested on:** commit `cb3c081`, **fresh clone** from GitHub plus `.env` only — Windows 11, Docker Desktop (WSL2), Spark container pinned to 2 CPUs / 4 GiB, landing folder in a Docker volume. `python run_all.py` (new volumes, `sql/001`…`006`, products = 26) → 2-minute feed (40 files, 3,219 rows) → `reconcile.py` **RESULT PASS**: ROWS 3,219 = 3,219, EVENTS 3,155, SCORE and SCORE5 3,155 / purchases 91 (20 Dec 2026, 17:24 UTC; `work/clean_clone_reconcile.txt`). The clean-clone run covers start-up and the live path only; rebuilding the day's history for a scoreboard change (runbook, Drill 2) was exercised in the Drill 2 rehearsal (`work/drills/drill2_notes.md`), not in the clean clone.

**Later commits** (after `cb3c081`): documentation and evidence files, and on 20 Dec, after the hygiene review, three code changes: the load-test script (`work/load_test/run_load_test.py`, rewritten for robustness, same measurement), a named helper and a `ready:` line in `jobs/stream_events.py`, and a comment in `sql/006`. The clean clone was not re-run for these. They were checked with a one-step trial load test on 20 Dec 2026, 19:48 UTC: the job printed `ready:`, asked 26/s, achieved 25.3/s, 1,622 rows read = 1,622 in the answer key, p95 7.4 s, drain 4.5 s (`work/load_test/trial_20261220.csv`).

## Deliverables

| Brief item | Where |
|---|---|
| 1. Diagnosis | [`data_findings.md`](data_findings.md) (12 findings, reconciled, ranked by risk) |
| 2. Pipeline + SQL for every table | [`jobs/`](jobs), [`sql/`](sql), [`run_all.py`](run_all.py) |
| 3. Decisions + latency | [`decisions/ADR-001…003`](decisions), [`latency_report.md`](latency_report.md) |
| 4. Load test + "Is Spark justified?" | [`work/load_test/`](work/load_test), [`decisions/ADR-004-is-spark-justified.md`](decisions/ADR-004-is-spark-justified.md) |
| 5. Freshness alert | [`jobs/freshness_alert.py`](jobs/freshness_alert.py), demonstrated in [`postmortem.md`](postmortem.md) |
| 6. Runbook + post-mortem | [`runbook.md`](runbook.md), [`postmortem.md`](postmortem.md) (Drill 1, self-run rehearsal), [`work/drills/drill2_notes.md`](work/drills/drill2_notes.md) (Drill 2, self-run rehearsal), [`work/drills/`](work/drills) |
| 7. Memo to Nana | [`client_memo.md`](client_memo.md) |
| 8. Improvement | [`improvement.md`](improvement.md), [`sql/005_cart_gap.sql`](sql/005_cart_gap.sql) |

## Requirements

- **Docker Desktop** (Windows/macOS; WSL2 on Windows) or Docker Engine with Compose v2. Check with `docker compose version`.
- **Python 3.10 or newer on the host**, standard library only. It runs `run_all.py` and the load-test script. Everything else runs in containers.
- **Inside the Spark container:** Python **3.10.12** (`.python-version`), Java 17 (Temurin 17.0.19), Spark/PySpark **4.1.3**, `psycopg[binary]==3.3.6`. Pinned in `spark/Dockerfile` and [`requirements.txt`](requirements.txt), which lists what `pip list` shows in the container. Lint tool: [`requirements-dev.txt`](requirements-dev.txt).
- **Port 4040** is used for Spark's monitoring page. If another lab's Spark already holds it, set `SPARK_UI_PORT=4042` in `.env`. This only moves the web page; the pipeline doesn't use the port.

## Setup (once)

1. **Create your `.env`** from the example. **Never commit it**: it's in `.gitignore`.
   ```
   copy .env.example .env        # PowerShell / cmd   (bash: cp .env.example .env)
   notepad .env
   ```
   Set:
   - `POSTGRES_PASSWORD` and `PGPASSWORD` to the **same** value of your choice.
   - `LANDING_DIR=spark_landing`, so the landing folder is a Docker volume. On the Windows shared-folder default, freshness breaks after about 2½ hours of feed. See `latency_report.md`.
2. **Build and start everything, in order:**
   ```
   python run_all.py
   ```
   This starts the containers, waits for the database, checks the landing folder is a volume, applies `sql/001` … `sql/006` in order (all re-runnable), then starts the streaming job and the freshness checker in the background.

## Run order

| Step | Command | What to expect |
|---|---|---|
| 1 | `python run_all.py` | "Ready." Products = 26 |
| 2 | `python run_all.py --status` | job and checker both `True` |
| 3 | open http://localhost:8025 | the alert inbox (Mailpit) |
| 4 | start a feed (below) | `batch N: …` lines in `jobs/logs/run_*.log` every ~5 s |
| 5 | `docker compose exec spark python3 /opt/kloudkart/jobs/reconcile.py` | after the feed stops: **RESULT PASS** |
| 6 | `python run_all.py --stop` | job and checker stopped; data and checkpoint kept |
| 7 | `docker compose --profile alerts down` | all containers stopped, **including Mailpit** (a plain `down` leaves profile services running and their ports taken); volumes kept |

**Feed (step 4).** The generator writes into the landing volume from its own short-lived container, so it doesn't use the Spark container's CPUs:
```
docker run --rm -v resourcesmodule5b_spark_landing:/opt/kloudkart/landing -v "${PWD}:/w" -w /w --entrypoint python3 kloudkart-spark:4.1.3 event_generator.py --cohort cohort_1 --out /opt/kloudkart/landing --minutes 2 --emit-truth truth/dev/smoke.json
```
In cmd, use `"%cd%:/w"` instead of `"${PWD}:/w"`. The volume name is `<folder name>_spark_landing`; `docker volume ls` shows yours.

**Re-upload test:** the same command with `--replay /opt/kloudkart/landing` instead of `--cohort … --emit-truth …`.

`run_all.py` wraps Docker Compose: it starts the stack with `docker compose --profile alerts up -d --build`, and `--stop` stops only the job and the checker. To stop the containers as well: `docker compose --profile alerts down` (data and checkpoint kept). Adding `-v` to that command **deletes** the database and landing volumes.

**Stop / recover / reset:** see [`runbook.md`](runbook.md), sections 3, 6–9. Never empty the tables while keeping the checkpoint.

## Measurements

```
python work/load_test/run_load_test.py --volume resourcesmodule5b_spark_landing --rates 26 160 640 1280 2560
python work/load_test/run_load_test.py --engine poll --volume resourcesmodule5b_spark_landing --rates 26 160 640 1280 2560
```
Each step resets the pipeline, runs a 3-minute feed at the asked rate, and appends one row to a results file. It stops at the first step where freshness breaks; the last step's tables are kept for inspection (`--reset-after` empties them when every step succeeded). Output files:

| Command | Results | Per step |
|---|---|---|
| first line (Spark job, Docker volume) | `work/load_test/results_volume.csv` | `truth/load/rate_<N>.json`, `jobs/logs/load_spark_vol_<N>.log` |
| second line (poller, Docker volume) | `work/load_test/results_poll_volume.csv` | `truth/load/rate_<N>.json`, `jobs/logs/load_poll_vol_<N>.log` |
| without `--volume` (bind-mounted `./landing`) | `results.csv`, `results_poll.csv` | as above, without `_vol` |

`--out <file>` writes elsewhere, for a trial that must not mix with these. Results and method: `latency_report.md`, ADR-004. The published rows (17 Dec) came from the script's earlier version; the 20 Dec version measures the same way but reads the achieved rate from the answer key instead of the generator's printed text (trial run: see "Tested on").

## Evidence index

Which committed file backs which claim. Job logs and answer keys are git-ignored by default
(`.gitignore`); the ones below were added on purpose because a document cites them.

| File | What it shows | Cited in |
|---|---|---|
| `jobs/logs/run_03.log` | Run 1 plus its re-upload in one batch (copies counted once), then run 2 refused as conflicts | `data_findings.md`, ADR-002 |
| `jobs/logs/run_04.log`, `truth/dev/run03.json` | Clean run 3: 5 minutes, 100 files, 7,896 rows; freshness 5.8 s median | `data_findings.md`, `latency_report.md` |
| `jobs/logs/run_05.log`, `jobs/logs/alert.log`, `truth/dev/run04.json` | Alert demo: job paused about 2 minutes on purpose. The `ERROR` and exception lines at 22:11:25 in `run_05.log` are Spark's heartbeat timeout (120 s) during that pause; the job resumed and batch 11 shows the 124.5 s delay. `alert.log` shows stale, reminder and recovered | `latency_report.md`, `runbook.md` |
| `jobs/logs/alert_02.log` | The checker after the timestamp-precision fix: 10 checks, 0 files waiting | `latency_report.md` |
| `jobs/logs/folder_3000.log`; `jobs/logs/volume_3000.log`, `truth/dev/run06.json` | Feed with 3,000 files already present: shared folder (fails, ≥ 25 s listing per cycle) vs Docker volume (5.3 s worst) | `latency_report.md`, ADR-004 |
| `truth/dev/run01.json`, `work/diagnosis/out/run01_profile.txt` | Run 1 answer key and the feed profile behind the findings | `data_findings.md` |
| `work/load_test/results*.csv`, `truth/load/rate_*.json` | Load test per rate (shared folder and volume, Spark job and poller) and the generator's answer key per rate | `latency_report.md`, ADR-004 |
| `jobs/logs/drill1*.log`, `work/drills/drill1_*`, `truth/drills/drill1.json` | Drill 1 (job killed mid-feed): logs, process and database checks, reconciliation, Mailpit screenshots | `postmortem.md` |
| `jobs/logs/run_20261220_1451.log`, `jobs/logs/drill2_restart.log`, `work/drills/drill2_*`, `truth/drills/drill2.json` | Drill 2 (scoreboard change): old-code run, restart on the same checkpoint, history rebuild, reconciliations | `work/drills/drill2_notes.md`, `runbook.md` |
| `work/improvement_demo.txt` | The carts-not-turning-into-purchases flag on Drill 1 data | `improvement.md` |
| `work/load_test/trial_20261220.csv`, `truth/load/trial_20261220_rate_26.json`, `jobs/logs/trial_20261220_load_spark_vol_26.log` | Trial step of the 20 Dec load-test script: ready signal, achieved rate from the answer key, rows read = answer key | this README ("Tested on") |
| `work/smoke_reconcile.txt`, `work/clean_clone_reconcile.txt`, `work/container_versions.txt` | Reconciliations of the 18 Dec smoke test and the 20 Dec clean clone; package versions inside the containers | this README, `requirements.txt` |

## Repository map

```
jobs/            stream_events.py (Spark job) · kk_clean.py (cleaning rules) · kk_sink.py (exactly-once writer)
                 poll_events.py (plain-Python comparison) · freshness_alert.py · reconcile.py
sql/             001–004 tables · 005 cart-gap improvement · 006 5-minute × device scoreboard (Drill 2) · demo_cart_gap.sql
decisions/       ADR-001 … ADR-004
work/            diagnosis/ (feed profile) · load_test/ (script + results) · drills/ (Drill 1 and Drill 2 evidence)
truth/           generator answer keys used for reconciliation
jobs/logs/       selected run logs kept as evidence (others are git-ignored)
```
