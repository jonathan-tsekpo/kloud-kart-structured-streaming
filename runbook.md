# Runbook — Kloud Kart live shopper events

> For a teammate on call who has never seen this code. Every command runs in **PowerShell, in the project folder** (the folder holding `docker-compose.yml`), unless it says otherwise.
> **Test it cold:** someone else should follow it from step 1 before the drills.

## 1. What is running, in one paragraph

The storefront drops CSV files of shopper events into a **landing folder**, which is a Docker volume (`spark_landing`). A **streaming job** (`jobs/stream_events.py`, Spark) checks the folder every 5 seconds. It reads the new files, cleans the rows, and writes each batch to **PostgreSQL** in one all-or-nothing step:
- `shopper_events`: one row per event
- `shopper_events_quarantine`: rows kept out, with a reason
- `category_scoreboard`: views / cart adds / purchases per category per minute
- `ingest_batches`: one row per batch

Spark records which files it has finished in a **checkpoint** folder (`checkpoints/events_v1`). A separate **freshness checker** (`jobs/freshness_alert.py`) emails the on-call inbox when new data takes more than 30 seconds to become queryable.

Duplicates are refused by the database (by event ID), not by the checkpoint. That fact decides almost every recovery step below.

## 2. One-time setup

1. Copy `.env.example` to `.env` and set `POSTGRES_PASSWORD` and `PGPASSWORD` to the same value. Set `LANDING_DIR=spark_landing`. **Never commit `.env`**: it's in `.gitignore`.
2. Start everything:
   ```
   docker compose --profile alerts up -d --build
   ```
3. Create the tables, in this order:
   ```
   Get-Content sql/001_tables.sql | docker compose exec -T db psql -U kloudkart -d kloudkart
   Get-Content sql/002_products_and_flags.sql | docker compose exec -T db psql -U kloudkart -d kloudkart
   Get-Content sql/003_processed_files.sql | docker compose exec -T db psql -U kloudkart -d kloudkart
   Get-Content sql/004_freshness_alerts.sql | docker compose exec -T db psql -U kloudkart -d kloudkart
   Get-Content sql/005_cart_gap.sql | docker compose exec -T db psql -U kloudkart -d kloudkart
   Get-Content sql/006_scoreboard_5min_device.sql | docker compose exec -T db psql -U kloudkart -d kloudkart
   ```
   (`python run_all.py` applies all six in this order.)
4. Check: `docker compose exec db psql -U kloudkart -d kloudkart -c "select count(*) from products;"` → **26**.

## 3. Start, stop, check

**Start the job** (in the background, so it survives closing the window; pick a new log name each time):
```
docker compose exec -d spark bash -c "spark-submit /opt/kloudkart/jobs/stream_events.py > /opt/kloudkart/jobs/logs/run_YYYYMMDD_HHMM.log 2>&1"
```
⚠️ Never start it without `-d`. A job started in an open window dies when the window closes, with no error in the log (this happened on 17 Dec, 19:34).

**Start the freshness checker:**
```
docker compose exec -d spark bash -c "python3 /opt/kloudkart/jobs/freshness_alert.py > /opt/kloudkart/jobs/logs/alert_YYYYMMDD_HHMM.log 2>&1"
```

**Stop the job** (safe at any time, see section 6):
```
docker compose exec spark pkill -f stream_events.py
```

**Is it running?**
```
docker compose exec spark ps -eo pid,etime,args
```
Look for a line containing `stream_events.py`. Only `sleep infinity` and `ps` means the job is **not running**.

**What is it doing?** Open `jobs/logs/<current log>.log` in the project folder. A healthy job prints a line like this every ~5 s while the feed runs:
```
batch 57: files=2 rows=161 inserted=158 duplicates=1 quarantined=2 (conflicts 0) reasons={...} worst landed->queryable=5.2s
```
You can also watch it in the Spark UI at http://localhost:4040 (Structured Streaming tab) while it runs. If `SPARK_UI_PORT` is set in `.env` (e.g. 4042, because another lab's Spark holds 4040), use that port instead.

**Two labs on one machine:** `docker compose` acts on the `docker-compose.yml` of the folder you're in. Check the prompt ends in this project's folder before any command. Stop another lab's stack with `docker compose stop` **in that lab's folder**. To stop **all** of this project's containers, use `docker compose --profile alerts down`: a plain `docker compose down` leaves Mailpit running and port 1025 taken (found in the fresh-clone test, 20 Dec).

**How fresh is the data?**
```
docker compose exec db psql -U kloudkart -d kloudkart -c "select batch_id, committed_at, now()-committed_at as since_last_batch, extract(epoch from committed_at-oldest_file_landed) as worst_wait_s from ingest_batches order by batch_id desc limit 5;"
```

## 4. Healthy, behind, stuck or dead

| State | What you see | What to do |
|---|---|---|
| **Healthy** | process running; new `batch N:` lines every ~5 s; `worst landed->queryable` under ~10 s; checker log says `state=fresh` | nothing |
| **Behind** | process running; batch lines appear but `worst landed->queryable` climbs; log shows `Current batch is falling behind … spent N ms` | section 5, "Job running but behind" |
| **Stuck** | process running; **no new batch lines** for over a minute while files keep landing | collect the log, stop the job, start it again (section 3). Do **not** delete the checkpoint |
| **Dead** | no `stream_events.py` process | read the end of the log for a `Traceback`, then start the job again (section 3). Do **not** delete the checkpoint |

## 5. When the freshness alert fires

**Who acts:** whoever is on call for analytics, i.e. the person reading the inbox at http://localhost:8025 (in production, the analytics on-call address).

**What the email means:** at least one landed file has waited more than 30 s without its rows being queryable. You get **one** "STALE" email, a reminder every **15 minutes** if it continues, and **one** "fresh again" email after two good checks in a row (15 s apart).

**First steps, in order:**
1. **Is the job running?** (section 3). If it's dead, start it. That's usually the whole fix.
2. **Read the last lines of the job log.**
   - `Traceback` → it crashed. Start it again and keep the log for the post-mortem.
   - `Listed N file(s) in M ms` with M in seconds → the landing folder has become slow to list. Check `LANDING_DIR` in `.env` is `spark_landing` (a volume). On the Windows shared folder, 3,000 files took 25–31 s **per check** (17 Dec, 22:27).
   - `falling behind` → see "Job running but behind" below.
3. **Tell Nana's analyst** that the scoreboard is behind and when you expect it back (one message, not one per reminder).

**Job running but behind:**
- Check the feed rate: files per minute in the landing folder. Normal is about 20 files a minute, roughly 26 events/s.
- Measured on 2 CPUs / 4 GiB: the job stays under 30 s up to at least 160 events/s (tripled volume plus a flash sale). On the Windows folder it broke at 640 events/s. See `latency_report.md`.
- If the feed is far above that, the job will catch up when the burst ends. **Nothing is lost**, only late.
- If the feed is normal and the job is still behind, check the machine (Docker Desktop CPU and memory, other heavy programs), then stop and start the job.

**The alert says stale, but the job is fine:** check the checker's own log (`jobs/logs/alert_*.log`). A false alarm at the end of a run was fixed on 17 Dec (time precision). If you see one again, write down the file name and time.

## 6. Drill 1 — the job dies mid-batch

**What was in flight when it died?** In the checkpoint folder, `checkpoints/events_v1/offsets/` holds one file per batch Spark has **planned**, and `commits/` one file per batch Spark has **finished**. The highest number in `offsets/` without a matching file in `commits/` is the batch that was in flight. Then check whether the database committed it:
```
docker compose exec db psql -U kloudkart -d kloudkart -c "select * from ingest_batches order by batch_id desc limit 3;"
```
- **Batch in flight is NOT in `ingest_batches`:** the database threw the whole batch away (nothing becomes visible before COMMIT). Spark will run it again on restart.
- **Batch in flight IS in `ingest_batches`:** the database committed it, but Spark didn't get to record that. On restart Spark runs it again, the job sees the batch ID, prints `already committed earlier, skipping (retry)`, and stores nothing twice.

**Recovery steps:**
1. Confirm the job is dead (section 3, `ps`). Note the time.
2. **Do not delete or edit anything** in `checkpoints/` or in the database.
3. Record the batch in flight (above).
4. Start the job with a new log name (section 3).
5. Watch the log until the in-flight batch number appears again, either a normal `batch N:` line or `already committed earlier, skipping (retry)`, and new batches follow.
6. Wait until the checker says `0 file(s) waiting`, or no new files have landed for 10 s.
7. **Prove nothing was lost or counted twice:**
   ```
   docker compose exec spark python3 /opt/kloudkart/jobs/reconcile.py
   ```
   It re-cleans **every** file in the landing folder from scratch and compares with the database:
   - `ROWS`: every data line was read. `NOTE` is fine after a re-run batch: those rows were read twice and refused.
   - `EVENTS`: the stored event IDs equal what a fresh re-clean expects, none missing and none extra.
   - `SCORE`: every scoreboard cell equals a fresh count of the stored events.

   **`RESULT PASS` is the proof.** Save the output in `work/drills/`.
8. If the instructor's feed came with an answer key (`--emit-truth`), also compare its total rows with `ROWS`.

## 7. Drill 2 — a scoreboard change the checkpoint can't absorb

*Rehearsed 20 Dec 2026 (5-minute × device scoreboard, `sql/006_scoreboard_5min_device.sql`): see `work/drills/drill2_notes.md`.*

**Why our job is different.** Spark holds **no running totals** in this design (ADR-002): counting happens in PostgreSQL. So a change to *how the scoreboard is aggregated* (different minute size, an extra column, a different grouping) is a change to the database step and the scoreboard table, not to Spark's checkpoint state. If the change also alters what Spark reads, start a **new checkpoint** (step 4b). That's safe, because duplicates are refused by event ID.

**Steps:**
1. **Write the change down** exactly as the instructor gave it. Write the new table's `CREATE TABLE`, plus a `INSERT … SELECT … GROUP BY` that builds it from `shopper_events`, in `sql/007_<change>.sql`.
2. **Stop the job** (section 3). New files keep landing and wait in the folder. Nothing is lost; the alert may fire, which is expected during a deploy.
3. **Build the new scoreboard with today's history**, in one transaction, from the stored events (which hold every accepted event, including late ones, at its true time):
   ```
   Get-Content sql/007_<change>.sql | docker compose exec -T db psql -U kloudkart -d kloudkart
   ```
4. **Switch the job** to write the new scoreboard (code change in `jobs/kk_sink.py`), then start it.
   - **a.** If Spark's own query is unchanged: keep the checkpoint. Start with a new log name.
   - **b.** If the change touches what Spark reads: **rename** (don't delete) the old checkpoint folder to `checkpoints/events_v1_old_<date>`, and start with a new query name so Spark uses a new checkpoint:
     ```
     docker compose exec -d -e KK_QUERY_NAME=events_v2 spark bash -c "spark-submit /opt/kloudkart/jobs/stream_events.py > /opt/kloudkart/jobs/logs/drill2.log 2>&1"
     ```
     Spark will re-read every file in the folder once. Every old event is refused by its ID, and only events that landed during the switch are new. With the landing folder in a volume, 3,000 files took 95 s (17 Dec).
5. **Prove the switch-over** counted nothing twice and skipped nothing:
   - `reconcile.py` → `RESULT PASS` for events.
   - The new scoreboard's totals equal a fresh count from `shopper_events`. `reconcile.py` checks the 5-minute × device scoreboard as `SCORE5`; add a similar check for any other new table.
   - The batch log shows no gap: the first batch after the restart covers the files that landed while the job was stopped.
6. Keep the old checkpoint folder until the proof passes, then delete it.

## 8. When is it safe to delete a checkpoint?

| Situation | Safe? | Why |
|---|---|---|
| Delete the checkpoint, **keep the tables** | **Safe, but slow** | Spark re-reads every file in the folder. Every event is refused by its ID, so nothing is counted twice. It costs time (95 s per 3,000 files on a volume), and the alert may fire meanwhile. |
| **Truncate the tables, keep the checkpoint** | **Never** | Spark believes those files are done and won't re-read them. **The data is lost from the database.** |
| Delete both | Only for a **test reset** | Everything is rebuilt from what's in the folder. Needed between test runs because the generator reuses event IDs on every run of a cohort. |
| Delete the checkpoint **while the job runs** | **Never** | Stop the job first. |

## 9. Test reset (between measured runs only — never in production)

```
docker compose exec spark pkill -f stream_events.py
docker compose exec spark pkill -f freshness_alert.py
docker compose exec spark find /opt/kloudkart/landing -maxdepth 1 -name "events_*.csv" -delete
Remove-Item -Recurse -Force checkpoints\events_v1
docker compose exec db psql -U kloudkart -d kloudkart -c "truncate shopper_events, shopper_events_quarantine, category_scoreboard, ingest_batches, processed_files;"
```

## 10. Running the feed (tests and drills)

The landing folder is a Docker volume, so the generator runs in its own short-lived container. It doesn't use the Spark container's 2 CPUs.
```
docker run --rm -v resourcesmodule5b_spark_landing:/opt/kloudkart/landing -v "${PWD}:/w" -w /w --entrypoint python3 kloudkart-spark:4.1.3 event_generator.py --cohort cohort_1 --out /opt/kloudkart/landing --minutes 5 --emit-truth truth/dev/runNN.json
```
Re-upload test:
```
docker run --rm -v resourcesmodule5b_spark_landing:/opt/kloudkart/landing -v "${PWD}:/w" -w /w --entrypoint python3 kloudkart-spark:4.1.3 event_generator.py --replay /opt/kloudkart/landing --out /opt/kloudkart/landing
```

## 11. Housekeeping

- **The landing folder only grows** (about 1,200 files an hour at today's rate). On a volume, listing 3,000 files showed no slowdown, but a week is about 200,000 files and hasn't been measured.
- Follow-up (owner: Jonathan): measure listing at a week's worth of files and agree a retention rule with the web team, for example moving files older than 7 days out of the folder. Never move recent files: the generator numbers new files from what's in the folder, and reused names could be skipped.
