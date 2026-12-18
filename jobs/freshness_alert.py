"""
freshness_alert.py - tells a person when Nana's numbers stop being fresh.

Every CHECK seconds it asks one question: has any file in the landing folder
been waiting more than LIMIT seconds without its rows being queryable?
"Queryable" = the file's landing time is covered by a committed batch in
ingest_batches (works for the Spark job and the plain-Python poller alike).

Repeat behaviour (so a flash sale doesn't bury the on-call person in mail):
  - one 'stale' email when the wait first passes LIMIT
  - a 'reminder' only every REMIND seconds while it stays stale
  - one 'recovered' email after CLEAR_CHECKS checks in a row under LIMIT
Every email is also written to freshness_alerts and printed to the log.

Run it in the Spark container (it can see the landing folder, the database
and the mail catcher):
    docker compose --profile alerts up -d
    docker compose exec -d spark bash -c \
      "python3 /opt/kloudkart/jobs/freshness_alert.py > /opt/kloudkart/jobs/logs/alert.log 2>&1"
Inbox: http://localhost:8025

No password: the database is reached through the PG* environment variables;
the mail catcher needs none.
DRAFT (Claude, 2026-12-17) for Jonathan to run and explain.
"""

from __future__ import annotations

import datetime as dt
import os
import smtplib
import time
from email.message import EmailMessage
from pathlib import Path

import psycopg

UTC = dt.timezone.utc
LANDING = Path(os.environ.get("LANDING_DIR", "/opt/kloudkart/landing"))
LIMIT = float(os.environ.get("KK_FRESHNESS_LIMIT_S", "30"))
CHECK = float(os.environ.get("KK_CHECK_EVERY_S", "15"))
REMIND = float(os.environ.get("KK_REMIND_EVERY_S", "900"))
CLEAR_CHECKS = int(os.environ.get("KK_CLEAR_AFTER_CHECKS", "2"))
SMTP_HOST = os.environ.get("KK_SMTP_HOST", "mailpit")
SMTP_PORT = int(os.environ.get("KK_SMTP_PORT", "1025"))
MAIL_TO = os.environ.get("KK_ALERT_TO", "oncall-analytics@kloudkart.example")
MAIL_FROM = os.environ.get("KK_ALERT_FROM", "freshness-alert@kloudkart.example")

FIRST_STEPS = """What to do first (runbook.md, "Freshness alert"):
 1. Is the job running?  docker compose exec spark ps -eo pid,etime,args
 2. What does its log say last?  jobs/logs/<current run>.log
 3. If it is not running: start it with the runbook's start command
    (do NOT delete the checkpoint). If it is running but slow: check the
    feed rate and the machine, then follow "Job running but behind"."""


def oldest_waiting(conn) -> tuple[float, int, dt.datetime | None]:
    """(seconds the oldest not-yet-queryable file has waited, how many wait, its landing time)."""
    covered = conn.execute("SELECT max(newest_file_landed) FROM ingest_batches").fetchone()[0]
    now = dt.datetime.now(UTC)
    waiting = []
    for p in LANDING.glob("events_*.csv"):
        # Spark records a file's landing time to the millisecond; the file
        # system gives microseconds. Compare at Spark's precision, or the last
        # file of a run looks "not yet loaded" for ever (false alarm, 22:15).
        ms = p.stat().st_mtime_ns // 1_000_000
        landed = dt.datetime.fromtimestamp(ms // 1000, UTC).replace(microsecond=(ms % 1000) * 1000)
        if covered is None or landed > covered:
            waiting.append(landed)
    if not waiting:
        return 0.0, 0, None
    first = min(waiting)
    return (now - first).total_seconds(), len(waiting), first


def send(conn, kind: str, wait_s: float, n: int, since: dt.datetime | None, detail: str) -> None:
    subject = {
        "stale": f"[Kloud Kart] Shopper numbers are STALE: data waiting {wait_s:.0f} s (limit {LIMIT:.0f} s)",
        "reminder": f"[Kloud Kart] STILL STALE since {since:%H:%M:%S} UTC: data waiting {wait_s:.0f} s",
        "recovered": "[Kloud Kart] Shopper numbers are fresh again",
    }[kind]
    body = (
        f"{detail}\n\nOldest waiting file has waited: {wait_s:.1f} s\n"
        f"Files waiting: {n}\nStale since: {since:%Y-%m-%d %H:%M:%S} UTC\n"
        f"Checked at: {dt.datetime.now(UTC):%Y-%m-%d %H:%M:%S} UTC\n"
    )
    if kind != "recovered":
        body += "\n" + FIRST_STEPS + "\n"
    msg = EmailMessage()
    msg["Subject"], msg["From"], msg["To"] = subject, MAIL_FROM, MAIL_TO
    msg.set_content(body)
    try:
        with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=10) as s:
            s.send_message(msg)
        delivered = "sent"
    except OSError as e:  # mail down must not stop the checker
        delivered = f"MAIL FAILED: {e}"
    conn.execute(
        """INSERT INTO freshness_alerts (kind, oldest_wait_s, waiting_files, stale_since, detail)
                    VALUES (%s, %s, %s, %s, %s)""",
        (kind, round(wait_s, 1), n, since, delivered),
    )
    conn.commit()
    print(f"{dt.datetime.now(UTC):%H:%M:%S} ALERT {kind.upper()} {delivered}: {subject}", flush=True)


def main() -> None:
    print(
        f"ready: limit={LIMIT}s check={CHECK}s remind={REMIND}s clear_after={CLEAR_CHECKS} "
        f"mail={SMTP_HOST}:{SMTP_PORT} to={MAIL_TO}",
        flush=True,
    )
    stale_since = None  # when the current stale spell started (None = fresh)
    last_mail = 0.0
    ok_streak = 0
    worst = 0.0
    with psycopg.connect("", autocommit=False) as conn:
        while True:
            tick = time.monotonic()
            try:
                wait_s, n, first = oldest_waiting(conn)
                conn.commit()
            except psycopg.Error as e:
                conn.rollback()
                print(f"{dt.datetime.now(UTC):%H:%M:%S} check failed: {e}", flush=True)
                time.sleep(CHECK)
                continue
            print(
                f"{dt.datetime.now(UTC):%H:%M:%S} check: oldest waiting {wait_s:.1f}s, "
                f"{n} file(s) waiting, state={'STALE' if stale_since else 'fresh'}",
                flush=True,
            )
            if wait_s > LIMIT:
                ok_streak = 0
                worst = max(worst, wait_s)
                if stale_since is None:
                    stale_since = first or dt.datetime.now(UTC)
                    send(
                        conn,
                        "stale",
                        wait_s,
                        n,
                        stale_since,
                        "New shopper data has not reached the analytics database within "
                        f"{LIMIT:.0f} seconds of landing.",
                    )
                    last_mail = time.monotonic()
                elif time.monotonic() - last_mail >= REMIND:
                    send(
                        conn,
                        "reminder",
                        wait_s,
                        n,
                        stale_since,
                        "Shopper data is still not reaching the analytics database in time.",
                    )
                    last_mail = time.monotonic()
            elif stale_since is not None:
                ok_streak += 1
                if ok_streak >= CLEAR_CHECKS:
                    lasted = (dt.datetime.now(UTC) - stale_since).total_seconds()
                    send(
                        conn,
                        "recovered",
                        wait_s,
                        n,
                        stale_since,
                        f"Data is reaching the database within {LIMIT:.0f} s again. "
                        f"Stale for about {lasted:.0f} s; worst wait seen {worst:.0f} s.",
                    )
                    stale_since, ok_streak, worst = None, 0, 0.0
            time.sleep(max(0.0, CHECK - (time.monotonic() - tick)))


if __name__ == "__main__":
    main()
