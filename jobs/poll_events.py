"""
poll_events.py - the SIMPLER design, measured for "Is Spark justified?".

No Spark. One Python process checks the landing folder every few seconds,
reads every file it hasn't read yet, and writes them with exactly the same
cleaning (kk_clean) and the same exactly-once transaction (kk_sink) as the
Spark job. The list of files already read lives in PostgreSQL
(processed_files), committed together with the events - the job Spark's
checkpoint does in the Spark design.

Run it in the Spark container so it gets the same 2 CPUs / 4 GB:
    docker compose exec -d spark bash -c \
      "python3 /opt/kloudkart/jobs/poll_events.py > /opt/kloudkart/jobs/logs/poll.log 2>&1"

DRAFT (Claude, 2026-12-17) for Jonathan to run and explain.
"""
from __future__ import annotations

import datetime as dt
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kk_sink  # noqa: E402

UTC = dt.timezone.utc
LANDING = Path(os.environ.get("LANDING_DIR", "/opt/kloudkart/landing"))
INTERVAL = float(os.environ.get("KK_POLL_SECONDS", "5"))


def main() -> None:
    products = kk_sink.load_products()
    with kk_sink.connect() as c:
        done = {r[0] for r in c.execute("SELECT file_name FROM processed_files")}
        batch_id = c.execute("SELECT coalesce(max(batch_id), -1) + 1 FROM ingest_batches"
                             ).fetchone()[0]
    print(f"ready: landing={LANDING} interval={INTERVAL}s products={len(products)} "
          f"files already read={len(done)}", flush=True)
    while True:
        tick = time.monotonic()
        started = dt.datetime.now(UTC)
        # a set: on the Windows shared folder a listing taken while files are
        # being added can name the same file twice (seen in the load test as
        # 74-424 extra rows, all caught as copies) - read each file once
        new = sorted({p for p in LANDING.glob("events_*.csv") if p.name not in done})
        if new:
            lines = []
            for p in new:
                landed = dt.datetime.fromtimestamp(p.stat().st_mtime, UTC)
                for raw in p.read_text(encoding="utf-8").splitlines():
                    lines.append((raw, p.name, landed))
            names = [p.name for p in new]

            def record_files(cur, names=names, b=batch_id):
                cur.executemany("INSERT INTO processed_files (file_name, batch_id) "
                                "VALUES (%s, %s) ON CONFLICT DO NOTHING",
                                [(n, b) for n in names])

            kk_sink.write_lines(lines, batch_id, products, started, extra=record_files)
            done.update(names)
            batch_id += 1
        time.sleep(max(0.0, INTERVAL - (time.monotonic() - tick)))


if __name__ == "__main__":
    main()
