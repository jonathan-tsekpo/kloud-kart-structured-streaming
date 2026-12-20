# Drill 2 — scoreboard change the checkpoint can't absorb (self-run rehearsal, 20 Dec 2026)

> Self-run rehearsal on a live feed, following `runbook.md` section 7. The instructor had not run the drills by 20 Dec.

## The change

Nana asks for the live scoreboard **per 5 minutes, split by category and device** (phone, desktop, app). It used to be per minute and per category. The per-minute scoreboard stays, because existing queries use it.

## Decision: keep the checkpoint

In this design Spark keeps **no running totals**: duplicate checks and counting happen in PostgreSQL, in the same transaction as each batch (ADR-002). The aggregation change therefore lives in:
- the database (`sql/006_scoreboard_5min_device.sql`);
- one SQL statement in the writer (`jobs/kk_sink.py`).

Spark's own query (read new files, pass each batch on) is unchanged, so the existing checkpoint is still valid and was **kept**.

A new checkpoint would also have been safe, because every event is refused by its ID on re-read. But it would have re-read all 167 files for no gain.

## How the new scoreboard got correct history

`sql/006` creates `category_device_scoreboard_5m`, then **truncates and rebuilds it in one transaction** from `shopper_events`. That table holds every accepted event at its true event time, late ones included. From the restart onwards, the writer adds to **both** scoreboards from the same "newly stored rows" in the same statement, so the two can't disagree.

## Timeline (UTC)

| Time | What happened | Evidence |
|---|---|---|
| 14:51–14:52 | `python run_all.py` (old code); checkpoint created 14:52:00; 10-minute feed started | `jobs/logs/run_20261220_1451.log` |
| 14:57:06 | Last batch committed before the change: **batch 60** | `drill2_db_before.txt` |
| 14:57:10 | Spark planned **batch 61** (`offsets/61`); job stopped before it finished, no `commits/61` | checkpoint listing |
| ~14:58 | New code and `sql/006` deployed while the job was stopped; files kept landing | — |
| 14:59:51 | New scoreboard rebuilt: 127 cells, **7,789 events = 7,789 stored** | `drill2_rebuild.txt` |
| 15:00:18 | Job restarted on the **same checkpoint** | `jobs/logs/drill2_restart.log` |
| 15:00:26 | Early check (job not yet caught up): SCORE and SCORE5 PASS; ROWS/EVENTS show 5,029 events still waiting in the folder | `drill2_reconcile.txt` |
| 15:00:4x | **Batch 61 re-run** with its planned 2 files: 213 stored, 3 quarantined (never committed before the stop, so stored once now) | `drill2_restart.log` |
| 15:00:5x | **Batch 62**: the 80 files that landed during the switch, 5,939 stored | `drill2_restart.log` |
| 15:02:04 | Feed finished: 200 files, 15,639 rows (answer key) | `truth/drills/drill2.json` |
| after 15:02 | Batches 63–72 back to normal: 4.5–7.8 s landed → queryable | `drill2_restart.log` |

## Proof: nothing counted twice, nothing skipped

`reconcile.py` after the feed (`drill2_reconcile_final.txt`):

```
landing: 200 files, 15639 data lines | batches logged: 73
ROWS   PASS  rows read 15639 = data lines 15639
EVENTS PASS  15288 stored = 15288 expected from a fresh re-clean
SCORE  PASS  scoreboard 15288 = stored events 15288; purchases 440 = 440
SCORE5 PASS  5-min x device scoreboard 15288 = stored events 15288; purchases 440 = 440
RESULT PASS
```

- **Rows:** the 15,639 rows read equal the generator's answer key, so no file was skipped across the stop.
- **Events:** the stored events equal a from-scratch re-clean of all 200 files.
- **Both scoreboards** equal a fresh count of the stored events in every cell: the old one through the switch, and the new one including the rebuilt history.

## Impact

The scoreboard was stale for about **3 minutes** (14:57:06 → 15:00:5x) during the deploy. The oldest waiting file reached the database 246 s after landing. No count was lost or doubled.
