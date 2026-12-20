"""
reconcile.py - prove, from scratch, that the database holds every event in
the landing folder exactly once, and that the scoreboard matches the events.

Run it in the Spark container after the job has caught up (no files waiting):
    docker compose exec spark python3 /opt/kloudkart/jobs/reconcile.py

What it checks, independently of the streaming job's own bookkeeping:
  1. ROWS   every data line in every landing file was read:
            data lines in the folder == sum(rows_read) in ingest_batches
            (after a replay or a drill re-run, rows_read can be larger:
            reported, not failed - the re-read rows were refused as copies)
  2. EVENTS re-cleans ALL landing files in one pass with the same rules
            (kk_clean, file-name order = first wins) and compares the event
            ids it expects with the ids stored: none missing, none extra
  3. SCORE  the scoreboard equals a fresh count of the stored events,
            per minute and category: nothing counted twice, nothing skipped
  4. SCORE5 the same for the 5-minute x device scoreboard (sql/006), if present
Prints PASS/FAIL per check and exits non-zero on any FAIL.
No password: PG* environment variables only.
"""

from __future__ import annotations

import datetime as dt
import os
import sys
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kk_clean
import kk_sink

UTC = dt.timezone.utc
LANDING = Path(os.environ.get("LANDING_DIR", "/opt/kloudkart/landing"))


def landed_ms(p: Path) -> dt.datetime:
    ms = p.stat().st_mtime_ns // 1_000_000  # Spark's precision
    return dt.datetime.fromtimestamp(ms // 1000, UTC).replace(microsecond=(ms % 1000) * 1000)


def main() -> int:
    files = sorted(LANDING.glob("events_*.csv"))
    lines = []
    for p in files:
        t = landed_ms(p)
        for raw in p.read_text(encoding="utf-8").splitlines():
            lines.append((raw, p.name, t))
    res = kk_clean.clean_batch(lines, kk_sink.load_products())
    data_lines = len(lines) - res.header_lines
    expected = {e["event_id"] for e in res.events}

    fails = 0
    with kk_sink.connect() as c:
        read, batches = c.execute(
            "SELECT coalesce(sum(rows_read),0), count(*) FROM ingest_batches"
        ).fetchone()
        stored = {r[0] for r in c.execute("SELECT event_id FROM shopper_events")}
        score_diff = c.execute("""
            WITH fresh AS (
              SELECT date_trunc('minute', event_time) AS m, category,
                     count(*) FILTER (WHERE event_type='view')        AS v,
                     count(*) FILTER (WHERE event_type='add_to_cart') AS c,
                     count(*) FILTER (WHERE event_type='purchase')    AS p
              FROM shopper_events GROUP BY 1, 2)
            SELECT count(*) FROM fresh f
            FULL JOIN category_scoreboard s
              ON s.minute_start = f.m AND s.category = f.category
            WHERE coalesce(f.v,0) <> coalesce(s.views,0)
               OR coalesce(f.c,0) <> coalesce(s.cart_adds,0)
               OR coalesce(f.p,0) <> coalesce(s.purchases,0)""").fetchone()[0]
        has_5m = c.execute("SELECT to_regclass('category_device_scoreboard_5m') IS NOT NULL").fetchone()[0]
        score5 = None
        if has_5m:
            score5 = c.execute("""
                WITH fresh AS (
                  SELECT date_bin('5 minutes', event_time, TIMESTAMPTZ '2000-01-01 00:00:00+00') AS w,
                         category, coalesce(device, 'unknown') AS dev,
                         count(*) FILTER (WHERE event_type='view')        AS v,
                         count(*) FILTER (WHERE event_type='add_to_cart') AS c,
                         count(*) FILTER (WHERE event_type='purchase')    AS p
                  FROM shopper_events GROUP BY 1, 2, 3)
                SELECT count(*) FILTER (WHERE coalesce(f.v,0) <> coalesce(d.views,0)
                                           OR coalesce(f.c,0) <> coalesce(d.cart_adds,0)
                                           OR coalesce(f.p,0) <> coalesce(d.purchases,0)),
                       coalesce(sum(d.views + d.cart_adds + d.purchases), 0),
                       coalesce(sum(d.purchases), 0)
                FROM fresh f
                FULL JOIN category_device_scoreboard_5m d
                  ON d.window_start = f.w AND d.category = f.category AND d.device = f.dev""").fetchone()
        totals = c.execute("""SELECT (SELECT count(*) FROM shopper_events),
                                     (SELECT count(*) FROM shopper_events WHERE event_type='purchase'),
                                     (SELECT coalesce(sum(views+cart_adds+purchases),0) FROM category_scoreboard),
                                     (SELECT coalesce(sum(purchases),0) FROM category_scoreboard),
                                     (SELECT count(*) FROM shopper_events_quarantine)""").fetchone()

    print(f"landing: {len(files)} files, {data_lines} data lines | batches logged: {batches}")
    if read == data_lines:
        print(f"ROWS   PASS  rows read {read} = data lines {data_lines}")
    elif read > data_lines:
        print(
            f"ROWS   NOTE  rows read {read} > data lines {data_lines}: {read - data_lines} re-read "
            "(replay / re-run batch); EVENTS and SCORE decide whether any was counted twice"
        )
    else:
        fails += 1
        print(
            f"ROWS   FAIL  rows read {read} < data lines {data_lines}: "
            f"{data_lines - read} lines not read yet (job behind?) or lost"
        )

    missing, extra = expected - stored, stored - expected
    if not missing and not extra:
        print(f"EVENTS PASS  {len(stored)} stored = {len(expected)} expected from a fresh re-clean")
    else:
        fails += 1
        print(
            f"EVENTS FAIL  missing {len(missing)} (e.g. {sorted(missing)[:3]}), "
            f"extra {len(extra)} (e.g. {sorted(extra)[:3]})"
        )

    if score_diff == 0 and totals[2] == totals[0]:
        print(
            f"SCORE  PASS  scoreboard {totals[2]} = stored events {totals[0]}; "
            f"purchases {totals[3]} = {totals[1]}"
        )
    else:
        fails += 1
        print(
            f"SCORE  FAIL  {score_diff} minute/category cells differ; scoreboard {totals[2]} "
            f"vs events {totals[0]}; purchases {totals[3]} vs {totals[1]}"
        )
    if score5 is not None:
        if score5[0] == 0 and score5[1] == totals[0]:
            print(
                f"SCORE5 PASS  5-min x device scoreboard {score5[1]} = stored events {totals[0]}; "
                f"purchases {score5[2]} = {totals[1]}"
            )
        else:
            fails += 1
            print(
                f"SCORE5 FAIL  {score5[0]} window/category/device cells differ; "
                f"scoreboard {score5[1]} vs events {totals[0]}"
            )
    print(
        f"(quarantine holds {totals[4]} rows; fresh re-clean puts {len(res.quarantine)} "
        f"lines there, copies included)"
    )
    print("RESULT", "PASS" if fails == 0 else f"FAIL ({fails})")
    return 1 if fails else 0


if __name__ == "__main__":
    raise SystemExit(main())
