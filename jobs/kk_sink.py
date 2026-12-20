"""
kk_sink.py - write one batch of raw feed lines to PostgreSQL, exactly once.

Shared by the Spark job (stream_events.py) and the plain-Python poller
(poll_events.py), so the load-test comparison differs ONLY in how files are
found and batched, never in cleaning or writing.

One transaction per batch:
  1. skip the batch if ingest_batches already has its batch_id (a retry)
  2. INSERT events ON CONFLICT (event_id) DO NOTHING RETURNING the new ones
  3. rows the key refused: same fingerprint = harmless copy;
     different fingerprint = event_id_conflict -> quarantine (decision A)
  4. both scoreboards (per minute; per 5 minutes x device) += counts of
     the rows returned in step 2 only, in the same statement
  5. quarantine rows, (extra), batch log row, COMMIT
Connection details come from the PG* environment variables. No password here.
"""

from __future__ import annotations

import datetime as dt
from collections import Counter

import kk_clean
import psycopg

UTC = dt.timezone.utc


def connect():
    return psycopg.connect("", autocommit=False)  # "" = take PGHOST/PGUSER/PGPASSWORD/... from env


def load_products() -> dict[int, str]:
    with connect() as c:
        return dict(c.execute("SELECT product_id, category FROM products").fetchall())


EVENT_COLS = [
    "event_id",
    "event_time",
    "event_type",
    "event_type_raw",
    "session_id",
    "customer_id",
    "product_id",
    "category",
    "category_source",
    "quantity",
    "unit_price_ghs",
    "currency_raw",
    "device",
    "city",
    "source_file",
    "file_landed_at",
    "data_issues",
    "raw_fingerprint",
]


def write_lines(lines, batch_id: int, products: dict[int, str], started: dt.datetime, extra=None) -> None:
    """lines = [(raw_line, file_name, file_landed_at UTC)], any order.
    extra(cur) runs inside the same transaction before COMMIT (the poller
    records which files it has read there)."""
    if not lines:
        return
    lines = sorted(lines, key=lambda x: x[1])  # file-name order = first wins
    res = kk_clean.clean_batch(lines, products)
    landed = [x[2] for x in lines]
    files = len({x[1] for x in lines})

    with connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT 1 FROM ingest_batches WHERE batch_id = %s", (batch_id,))
        if cur.fetchone():
            print(f"batch {batch_id}: already committed earlier, skipping (retry)", flush=True)
            return

        now = dt.datetime.now(UTC)  # these rows become queryable at COMMIT, ms later
        cur.execute("CREATE TEMP TABLE b (LIKE shopper_events INCLUDING DEFAULTS) ON COMMIT DROP")
        with cur.copy(f"COPY b ({', '.join(EVENT_COLS)}, batch_id, ingested_at) FROM STDIN") as cp:
            for e in res.events:
                cp.write_row([e[c] for c in EVENT_COLS] + [batch_id, now])

        cur.execute(
            """
            WITH ins AS (
              INSERT INTO shopper_events SELECT * FROM b
              ON CONFLICT (event_id) DO NOTHING
              RETURNING event_time, category, event_type, device),
            per_minute AS (
              INSERT INTO category_scoreboard AS s
                     (minute_start, category, views, cart_adds, purchases, updated_at)
              SELECT date_trunc('minute', event_time), category,
                     count(*) FILTER (WHERE event_type = 'view'),
                     count(*) FILTER (WHERE event_type = 'add_to_cart'),
                     count(*) FILTER (WHERE event_type = 'purchase'), %(now)s
              FROM ins GROUP BY 1, 2
              ON CONFLICT (minute_start, category) DO UPDATE SET
                  views = s.views + EXCLUDED.views,
                  cart_adds = s.cart_adds + EXCLUDED.cart_adds,
                  purchases = s.purchases + EXCLUDED.purchases,
                  updated_at = EXCLUDED.updated_at)
            INSERT INTO category_device_scoreboard_5m AS d
                   (window_start, category, device, views, cart_adds, purchases, updated_at)
            SELECT date_bin('5 minutes', event_time, TIMESTAMPTZ '2000-01-01 00:00:00+00'),
                   category, coalesce(device, 'unknown'),
                   count(*) FILTER (WHERE event_type = 'view'),
                   count(*) FILTER (WHERE event_type = 'add_to_cart'),
                   count(*) FILTER (WHERE event_type = 'purchase'), %(now)s
            FROM ins GROUP BY 1, 2, 3
            ON CONFLICT (window_start, category, device) DO UPDATE SET
                views = d.views + EXCLUDED.views,
                cart_adds = d.cart_adds + EXCLUDED.cart_adds,
                purchases = d.purchases + EXCLUDED.purchases,
                updated_at = EXCLUDED.updated_at""",
            {"now": now},
        )

        cur.execute(
            """SELECT count(*) FROM shopper_events e JOIN b USING (event_id)
                       WHERE e.batch_id = %s""",
            (batch_id,),
        )
        inserted = cur.fetchone()[0]
        # refused rows whose content differs from the stored event = conflicts
        cur.execute(
            """SELECT b.event_id, b.source_file, b.file_landed_at
                       FROM b JOIN shopper_events e USING (event_id)
                       WHERE e.batch_id <> %s AND e.raw_fingerprint <> b.raw_fingerprint""",
            (batch_id,),
        )
        raw_by_id = {}
        for raw, fname, landed_at in lines:
            if not raw.startswith("event_id,"):
                raw_by_id.setdefault(raw.split(",", 1)[0], (raw, fname, landed_at))
        db_conflicts = cur.fetchall()
        for eid, fname, landed_at in db_conflicts:
            raw = raw_by_id.get(eid, ("", fname, landed_at))[0]
            res.quarantine.append(
                {
                    "reason": "event_id_conflict",
                    "event_id": eid,
                    "raw_fields": raw,
                    "source_file": fname,
                    "file_landed_at": landed_at,
                }
            )
        conflicts_db = sum(1 for q in res.quarantine if q["reason"] == "event_id_conflict")
        # every data row ends up in exactly one bucket:
        #   inserted + duplicates + quarantined == rows read
        duplicates = len(res.events) - inserted - len(db_conflicts) + res.exact_copies_in_batch

        for qr in res.quarantine:
            cur.execute(
                """INSERT INTO shopper_events_quarantine
                             (reason, event_id, raw_fields, source_file, file_landed_at, batch_id, ingested_at)
                           VALUES (%s,%s,%s,%s,%s,%s,%s)
                           ON CONFLICT (md5(raw_fields), reason) DO NOTHING""",
                (
                    qr["reason"],
                    qr["event_id"],
                    qr["raw_fields"],
                    qr["source_file"],
                    qr["file_landed_at"],
                    batch_id,
                    now,
                ),
            )

        if extra is not None:
            extra(cur)
        committed = dt.datetime.now(UTC)
        cur.execute(
            """INSERT INTO ingest_batches VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
            (
                batch_id,
                started,
                committed,
                files,
                len(lines) - res.header_lines,
                inserted,
                duplicates,
                len(res.quarantine),
                min(landed),
                max(landed),
            ),
        )
        conn.commit()

    lag = (committed - min(landed)).total_seconds()
    print(
        f"batch {batch_id}: files={files} rows={len(lines) - res.header_lines} "
        f"inserted={inserted} duplicates={duplicates} quarantined={len(res.quarantine)} "
        f"(conflicts {conflicts_db}) reasons={dict(Counter(q['reason'] for q in res.quarantine))} "
        f"worst landed->queryable={lag:.1f}s",
        flush=True,
    )
