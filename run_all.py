"""
run_all.py - set up and start the Kloud Kart live pipeline in the right order.

Run from this folder (where docker-compose.yml is), with Docker running and
your .env in place (copied from .env.example; never committed):

    python run_all.py            # 1-6 below: start containers, tables, job, alert
    python run_all.py --status   # is everything running? how fresh is the data?
    python run_all.py --stop     # stop the job and the alert checker (data kept)

Order:
  1. check .env exists (its contents are never read or printed)
  2. start the containers (PostgreSQL, Spark, mail catcher) and wait for the database
  3. warn if the landing folder is not a Docker volume (runbook section 5)
  4. create / update the tables: sql/001 ... sql/005, in order (all re-runnable)
  5. start the streaming job in the background (skipped if already running)
  6. start the freshness checker in the background (skipped if already running)
Then start a feed (README, "Run order", step 4).

Standard library only. Works in PowerShell, cmd or bash.
"""

from __future__ import annotations

import argparse
import datetime as dt
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SQL_FILES = [
    "sql/001_tables.sql",
    "sql/002_products_and_flags.sql",
    "sql/003_processed_files.sql",
    "sql/004_freshness_alerts.sql",
    "sql/005_cart_gap.sql",
    "sql/006_scoreboard_5min_device.sql",
]
PSQL = [
    "docker",
    "compose",
    "exec",
    "-T",
    "db",
    "psql",
    "-U",
    "kloudkart",
    "-d",
    "kloudkart",
    "-v",
    "ON_ERROR_STOP=1",
]


def run(args: list[str], stdin: str | None = None, check: bool = True) -> str:
    r = subprocess.run(args, input=stdin, capture_output=True, text=True, cwd=ROOT, check=False)
    if check and r.returncode != 0:
        sys.exit(f"FAILED: {' '.join(args[:6])} ...\n{r.stderr.strip()}")
    return r.stdout


def running(pattern: str) -> bool:
    out = run(["docker", "compose", "exec", "-T", "spark", "ps", "-eo", "args"], check=False)
    return any(pattern in line and "defunct" not in line for line in out.splitlines())


def stamp() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y%m%d_%H%M")


def start() -> None:
    print("1. .env present?")
    if not (ROOT / ".env").exists():
        sys.exit(
            "   no .env: copy .env.example to .env and set POSTGRES_PASSWORD "
            "and PGPASSWORD (same value), LANDING_DIR=spark_landing"
        )
    print("   yes (not read)")

    print("2. starting containers ...")
    run(["docker", "compose", "--profile", "alerts", "up", "-d", "--build"])
    for _ in range(60):
        if (
            subprocess.run(
                ["docker", "compose", "exec", "-T", "db", "pg_isready", "-U", "kloudkart"],
                cwd=ROOT,
                capture_output=True,
                check=False,
            ).returncode
            == 0
        ):
            break
        time.sleep(2)
    else:
        sys.exit("   database not ready after 120 s: docker compose logs db")
    print("   database ready")

    print("3. landing folder type:")
    cid = run(["docker", "compose", "ps", "-q", "spark"]).strip()
    mounts = run(
        ["docker", "inspect", cid, "--format", "{{range .Mounts}}{{.Destination}}={{.Type}} {{end}}"]
    )
    kind = next((m.split("=")[1] for m in mounts.split() if m.startswith("/opt/kloudkart/landing=")), "?")
    print(f"   {kind}")
    if kind != "volume":
        print(
            "   WARNING: landing is not a Docker volume. On a Windows shared folder,"
            " listing it passes 30 s after ~2.5 h of feed (latency_report.md)."
            " Set LANDING_DIR=spark_landing in .env and rerun."
        )

    print("4. tables:")
    for f in SQL_FILES:
        run(PSQL, stdin=(ROOT / f).read_text(encoding="utf-8"))
        print(f"   applied {f}")
    n = run([*PSQL, "-At", "-c", "select count(*) from products"]).strip()
    print(f"   products = {n} (expected 26)")

    print("5. streaming job:")
    if running("stream_events.py"):
        print("   already running - left alone")
    else:
        log = f"run_{stamp()}.log"
        run(
            [
                "docker",
                "compose",
                "exec",
                "-d",
                "spark",
                "bash",
                "-c",
                (f"spark-submit /opt/kloudkart/jobs/stream_events.py > /opt/kloudkart/jobs/logs/{log} 2>&1"),
            ]
        )
        print(f"   started, log: jobs/logs/{log}")

    print("6. freshness checker:")
    if running("freshness_alert.py"):
        print("   already running - left alone")
    else:
        log = f"alert_{stamp()}.log"
        run(
            [
                "docker",
                "compose",
                "exec",
                "-d",
                "spark",
                "bash",
                "-c",
                (f"python3 /opt/kloudkart/jobs/freshness_alert.py > /opt/kloudkart/jobs/logs/{log} 2>&1"),
            ]
        )
        print(f"   started, log: jobs/logs/{log}; inbox http://localhost:8025")

    print("\nReady. Start a feed: README.md, 'Run order', step 4.")


def status() -> None:
    print("streaming job running:", running("stream_events.py"))
    print("freshness checker running:", running("freshness_alert.py"))
    sql = (
        "select batch_id, committed_at, now() - committed_at as since, "
        "round(extract(epoch from committed_at - oldest_file_landed)::numeric, 1)"
        " as worst_wait_s from ingest_batches order by batch_id desc limit 3"
    )
    print(run([*PSQL, "-c", sql], check=False))


def stop() -> None:
    for p in ("stream_events.py", "freshness_alert.py"):
        run(["docker", "compose", "exec", "-T", "spark", "pkill", "-f", p], check=False)
        print(f"stopped {p} (if it was running); checkpoint and tables kept")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--status", action="store_true")
    g.add_argument("--stop", action="store_true")
    a = ap.parse_args()
    if a.status:
        status()
    elif a.stop:
        stop()
    else:
        start()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
