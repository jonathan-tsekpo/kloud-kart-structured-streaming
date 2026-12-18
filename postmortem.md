# Post-mortem — streaming job killed during a live feed (Drill 1, self-run rehearsal)

> **This is a self-run rehearsal**, not the instructor's drill: the instructor hadn't run the drills by 18 Dec. Jonathan killed the job himself at a time he chose, following `runbook.md`. If the instructor runs Drill 1 before submission, this document is replaced with that timeline.
> Blameless: it describes what the system allowed to happen, not who did what. Drafted by Claude from the logs listed under Evidence; Jonathan to review.

## Summary

At about 05:04 UTC on 18 Dec 2026, the streaming job that loads shopper events into the analytics database was killed with no warning (`kill -9`, the equivalent of a crash or a power cut) while the feed was running.

- **Detection:** the freshness alert emailed the on-call inbox about 40 seconds later.
- **Stale period:** for about **9 minutes**, new shopper activity didn't reach the database or the scoreboard.
- **Restart and catch-up:** after the job was restarted with the runbook's start command and the checkpoint left untouched, it caught up in one batch within 32 seconds.
- **Outcome:** a full reconciliation against the feed proved that **nothing was lost and nothing was counted twice**: 9,501 rows in, 9,299 events stored, 274 purchases, scoreboard equal to the events.

## Timeline (UTC, 18 Dec 2026)

| Time | What happened | Source |
|---|---|---|
| 05:02:52 | Freshness checker running: 0 files waiting | `drill1_alert.log` |
| 05:03:01 | Streaming job started (checkpoint `events_v1`, empty tables) | `drill1.log` |
| 05:03:1x | Feed started: 6 minutes, cohort `cohort_1`, answer key `truth/drills/drill1.json` | generator |
| 05:03:18 | First batch committed (6 files, 496 events stored) | `drill1.log`, `ingest_batches` |
| 05:04:09.9 | Landing time of the first file the job never got to read before dying | `drill1_alert.log` (42.5 s waiting at 05:04:52) |
| **05:04:11.4** | **Last batch committed before the crash: batch 10** (1 file, 111 events) | `ingest_batches`, `checkpoints/events_v1/commits/10` |
| **≈ 05:04:12–16** | **Job killed** (`pkill -9`). Exact second not logged. The bracket comes from commit 10 and the next trigger, which never wrote `offsets/11` | Jonathan; checkpoint |
| 05:04:22–05:04:37 | Checker sees 5, then 10 files waiting (12.4 s, 27.5 s): below the 30 s limit, so no email yet | `drill1_alert.log` |
| **05:04:52** | **STALE email sent**: "data waiting 42 s (limit 30 s)", 15 files waiting | `drill1_alert.log`, Mailpit |
| 05:05–05:12 | Feed kept landing files; the checker stayed in STALE (35 checks); no repeat emails (reminder interval 15 min) | `drill1_alert.log` |
| 05:09:02 | Feed finished: 120 files, 9,501 rows in total | `drill1.json` |
| 05:12:18 | Process and database check (runbook section 6): no `stream_events.py` process; database's last batch = 10 | `drill1_ps.txt`, `drill1_db_before.txt` |
| ≈ 05:11 | Checkpoint read: `offsets/0–10` and `commits/0–10`, no `offsets/11` → **no batch was in flight** | `checkpoints/events_v1` (listing) |
| **05:12:44** | **Job restarted** with the runbook's start command; checkpoint and tables untouched | `drill1_restart.log` |
| ≈ 05:13:16 | Batch 11 committed: **97 files, 7,682 rows** → 7,514 stored, 54 copies, 114 quarantined. Oldest file had waited 546 s | `drill1_restart.log` |
| 05:13:18 | **Reconciliation: RESULT PASS** | `work/drills/drill1_reconcile.txt` |
| 05:13:38 | **RECOVERED email sent** (two fresh checks in a row) | `drill1_alert.log`, Mailpit |

## Detection

- **How:** the freshness alert (`jobs/freshness_alert.py`), by email to the on-call inbox. Not a person noticing a frozen scoreboard.
- **How long:** the first unread file landed at 05:04:09.9 and the email went out at 05:04:52, **about 42 s later**, or 36–40 s after the kill. That's the 30 s limit plus up to one 15 s check interval, as designed.
- **Noise:** exactly one STALE email and one RECOVERED email for a 9-minute incident. No email per check.

## Impact on Nana's numbers

- **Freshness:** between 05:04:10 and 05:13:16 (about **9 minutes**), shopper activity didn't reach the database or the scoreboard. 97 files and 7,682 rows were delayed, up to 546 s for the oldest.
- **Correctness: no effect.** `reconcile.py` re-cleaned all 120 landing files from scratch and compared:
  - **ROWS PASS**: 9,501 data lines in the folder = 9,501 read = 9,501 in the generator's answer key (120 files).
  - **EVENTS PASS**: 9,299 stored = 9,299 expected, none missing, none extra.
  - **SCORE PASS**: the scoreboard holds 9,299 events and 274 purchases, equal to the stored events in every minute and category.
  - The same feed in an uninterrupted run (run 4, 17 Dec) also stored 9,299 events, so the crash changed nothing.

## What was in flight, and what happened to it

**Nothing was in flight.** The kill landed in the gap after batch 10 committed (05:04:11.4) and before Spark planned batch 11. The checkpoint had `offsets/10` and `commits/10` but no `offsets/11`, and the database's last batch was 10.

On restart, Spark compared the folder with its checkpoint, found the 97 files it hadn't read, and processed them as batch 11.

This rehearsal did **not** test the harder case: a kill **during** a batch's database transaction. Two outcomes are possible there:
- Crash **before** the commit: PostgreSQL discards the half-written batch, and Spark re-runs it.
- Crash **after** the commit but before Spark records it: the re-run is skipped by its batch ID, and copies are refused by event ID.

Both paths are covered by design (ADR-001, ADR-002) and were exercised on 17 Dec, when batch 0 crashed twice before committing and was re-run cleanly at 19:48. They weren't exercised under a deliberate kill. See action 2.

## Contributing factors

1. **The job has no automatic restart.** Once killed, it stays dead until a person runs the start command. Most of the 9-minute impact was the wait for a person to act (05:04:52 → 05:12:44, about 8 minutes). The job itself caught up in 32 s.
2. **The alert can only say that data is late, not why.** The person on call has to work out "dead" vs "behind" from the runbook (`ps`, log, checkpoint), which took a few minutes.
3. **Each `docker compose exec` start leaves a finished "zombie" process behind** in the Spark container (13 seen in `drill1_ps.txt`). It's harmless, but it clutters the `ps` check the runbook relies on.

## What went well

- The alert fired once, within the designed time, and cleared itself once, with no flood of emails.
- The runbook's section 6 steps (process check, last committed batch, checkpoint offsets vs commits) gave a clear answer about what was in flight before anything was restarted.
- Restarting with the checkpoint untouched recovered everything in one batch.
- The reconciliation is independent of the job's own bookkeeping: it re-derives the expected events from the raw files. That turned "nothing lost, nothing doubled" from a claim into a check.

## Follow-up actions

| # | Action | Owner | By |
|---|---|---|---|
| 1 | Run the job under an automatic restart (a small loop or the container's restart policy), so a crash costs seconds, not a person's response time. Re-run this rehearsal to measure the gain | Jonathan | before production use |
| 2 | Rehearse a kill **during** a database write (pause the job mid-batch, then kill it) to exercise the "batch in flight" path under a deliberate crash, and reconcile | Jonathan | 18 Dec, before submission if time allows |
| 3 | Make the STALE email state whether the job process is running, so the first diagnosis comes with the alert | Jonathan | next change to `freshness_alert.py` |
| 4 | Start container processes with an init process (`docker compose exec --init` or `init: true` in compose) so finished runs don't leave zombie entries | Jonathan | with action 1 |
| 5 | Ask the programme lead whether the instructor's drills will run before the deadline, and whether this documented rehearsal is acceptable meanwhile | Jonathan | 18 Dec morning |

## Evidence

Under `jobs/logs/`: `drill1.log`, `drill1_restart.log`, `drill1_alert.log`.

Under `work/drills/`: `drill1_ps.txt`, `drill1_db_before.txt`, `drill1_reconcile.txt`.

Also: the checkpoint listing of `checkpoints/events_v1/offsets` and `commits` (read at 05:11), `truth/drills/drill1.json`, and Mailpit screenshots of the two emails: `work/drills/drill1_mailpit_stale.png` (STALE, sent 05:04:52: 42.5 s, 15 files, stale since 05:04:10) and `work/drills/drill1_mailpit_recovered.png` (sent 05:13:38: "stale for about 568 s; worst wait seen 538 s"; the checker saw 538 s at its last stale check, and the job log's 546 s is the same file measured at commit).
