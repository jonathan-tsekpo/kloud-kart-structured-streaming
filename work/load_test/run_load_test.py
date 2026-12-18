"""
run_load_test.py - repeatable load test for the 5B pipeline.

Run from the 5B folder on your machine (not in a container), with the
compose stack up:

    python work/load_test/run_load_test.py                    # default steps
    python work/load_test/run_load_test.py --rates 25 100 400 --minutes 2
    python work/load_test/run_load_test.py --engine poll --rates 26 160 640
    python work/load_test/run_load_test.py --volume resourcesmodule5b_spark_landing
        (landing in a Docker volume, LANDING_DIR=spark_landing in .env: the
         generator then runs in its own short-lived container from the Spark
         image, so it does not use the Spark container's 2 CPUs)
        (the plain-Python poller, jobs/poll_events.py; needs sql/003 first)

For each step (asked-for events per second) it:
  1. resets: stops the job, empties landing/, deletes the checkpoint,
     truncates the tables (the generator re-uses event ids on every run,
     so steps must not see each other's data)
  2. starts the streaming job in the background and waits until it is ready
  3. runs event_generator.py --rate N for --minutes, with an answer key
  4. waits for the job to finish everything that landed (drain)
  5. reads ingest_batches and records, per step: asked rate, achieved rate,
     landed->queryable median / p95 / max, batches over 30 s, drain time,
     rows read vs answer key, and the Spark container's CPU / memory limits
Stops after the first step where freshness breaks (p95 > 30 s or the job
can't drain) or the generator can't reach 80% of the asked rate.

Results: work/load_test/results.csv (one row per step, appended).
No password is read or printed: psql runs inside the db container.
DRAFT (Claude, 2026-12-17) for Jonathan to run and explain.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path.cwd()
LANDING = ROOT / "landing"
CHECKPOINT = ROOT / "checkpoints" / "events_v1"
TRUTH_DIR = ROOT / "truth" / "load"
OUT = ROOT / "work" / "load_test" / "results.csv"
JOB = "/opt/kloudkart/jobs/stream_events.py"
POLLER = "/opt/kloudkart/jobs/poll_events.py"
ENGINE = "spark"
VOLUME = ""  # set by --volume: landing lives in this Docker volume
IMAGE = "kloudkart-spark:4.1.3"


def sh(args, check=False, capture=True):
    r = subprocess.run(args, capture_output=capture, text=True, check=False)
    if check and r.returncode != 0:
        sys.exit(f"command failed: {' '.join(args)}\n{r.stderr}")
    return r


def psql(sql: str) -> list[list[str]]:
    r = sh(
        [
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
            "-At",
            "-F",
            ",",
            "-c",
            sql,
        ],
        check=True,
    )
    return [line.split(",") for line in r.stdout.strip().splitlines() if line]


def container_limits() -> tuple[str, str]:
    cid = sh(["docker", "compose", "ps", "-q", "spark"], check=True).stdout.strip()
    out = sh(
        ["docker", "inspect", cid, "--format", "{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}"], check=True
    ).stdout.split()
    cpus = int(out[0]) / 1e9 if out[0] != "0" else "unlimited"
    mem = f"{int(out[1]) / 2**30:.1f} GiB" if out[1] != "0" else "unlimited"
    return str(cpus), mem


def reset() -> None:
    sh(["docker", "compose", "exec", "-T", "spark", "pkill", "-f", "_events.py"])
    time.sleep(3)
    if VOLUME:
        sh(
            [
                "docker",
                "compose",
                "exec",
                "-T",
                "spark",
                "find",
                "/opt/kloudkart/landing",
                "-maxdepth",
                "1",
                "-name",
                "events_*.csv",
                "-delete",
            ],
            check=True,
        )
    else:
        for f in LANDING.glob("events_*.csv"):
            f.unlink()
    if CHECKPOINT.exists():
        shutil.rmtree(CHECKPOINT)
    psql(
        "TRUNCATE shopper_events, shopper_events_quarantine, "
        "category_scoreboard, ingest_batches" + (", processed_files" if ENGINE == "poll" else "")
    )


def start_job(tag: str) -> None:
    cmd = f"python3 {POLLER}" if ENGINE == "poll" else f"spark-submit {JOB}"
    log = ROOT / "jobs" / "logs" / f"{tag}.log"
    if log.exists():
        log.unlink()
    sh(
        [
            "docker",
            "compose",
            "exec",
            "-d",
            "spark",
            "bash",
            "-c",
            f"{cmd} > /opt/kloudkart/jobs/logs/{tag}.log 2>&1",
        ],
        check=True,
    )
    deadline = time.time() + 120
    while time.time() < deadline:
        ready = (
            (log.exists() and "ready:" in log.read_text(errors="replace"))
            if ENGINE == "poll"
            else (CHECKPOINT / "metadata").exists()
        )
        if ready:
            time.sleep(8)  # first (empty) trigger has passed
            return
        time.sleep(1)
    sys.exit(f"job did not start within 120 s - read jobs/logs/{tag}.log")


def run_step(rate: float, minutes: float) -> dict:
    tag = f"load_{ENGINE}{'_vol' if VOLUME else ''}_{int(rate)}"
    truth = TRUTH_DIR / f"rate_{int(rate)}.json"
    print(f"\n=== step: {rate:g} events/s for {minutes:g} min ===", flush=True)
    reset()
    start_job(tag)
    gen_start = dt.datetime.now(dt.timezone.utc)
    if VOLUME:
        rel = truth.relative_to(ROOT).as_posix()
        g = sh(
            [
                "docker",
                "run",
                "--rm",
                "-v",
                f"{VOLUME}:/opt/kloudkart/landing",
                "-v",
                f"{ROOT}:/w",
                "-w",
                "/w",
                "--entrypoint",
                "python3",
                IMAGE,
                "event_generator.py",
                "--cohort",
                "cohort_1",
                "--out",
                "/opt/kloudkart/landing",
                "--rate",
                str(rate),
                "--minutes",
                str(minutes),
                "--emit-truth",
                rel,
            ],
            check=True,
        )
    else:
        g = sh(
            [
                sys.executable,
                "event_generator.py",
                "--cohort",
                "cohort_1",
                "--out",
                str(LANDING),
                "--rate",
                str(rate),
                "--minutes",
                str(minutes),
                "--emit-truth",
                str(truth),
            ],
            check=True,
        )
    gen_end = dt.datetime.now(dt.timezone.utc)
    m = re.search(r"achieved ([\d,.]+) events/s", g.stdout)
    achieved = float(m.group(1).replace(",", "")) if m else float("nan")
    t = json.loads(truth.read_text())

    drained_at, drain_limit = None, time.time() + 300
    while time.time() < drain_limit:
        got = int(psql("SELECT coalesce(sum(rows_read),0) FROM ingest_batches")[0][0])
        if got >= t["rows"]:
            drained_at = dt.datetime.now(dt.timezone.utc)
            break
        time.sleep(3)
    time.sleep(6)

    s = psql("""
      SELECT count(*), coalesce(sum(rows_read),0), coalesce(sum(files),0),
        round(percentile_cont(0.5)  WITHIN GROUP (ORDER BY lat)::numeric, 1),
        round(percentile_cont(0.95) WITHIN GROUP (ORDER BY lat)::numeric, 1),
        round(max(lat)::numeric, 1), count(*) FILTER (WHERE lat > 30),
        round(avg(files)::numeric, 1)
      FROM (SELECT *, extract(epoch FROM committed_at - oldest_file_landed) AS lat
            FROM ingest_batches) b""")[0]
    cpus, mem = container_limits()
    row = {
        "engine": ENGINE,
        "measured_at_utc": gen_start.strftime("%Y-%m-%d %H:%M:%S"),
        "spark_cpus": cpus,
        "spark_memory": mem,
        "landing": (f"Docker volume {VOLUME}" if VOLUME else "Windows shared folder (bind mount)"),
        "asked_events_per_s": rate,
        "achieved_events_per_s": achieved,
        "minutes": minutes,
        "truth_files": t["batches"],
        "truth_rows": t["rows"],
        "batches": int(s[0]),
        "rows_read": int(s[1]),
        "files_read": int(s[2]),
        "files_per_batch_avg": s[7],
        "latency_median_s": s[3],
        "latency_p95_s": s[4],
        "latency_max_s": s[5],
        "batches_over_30s": int(s[6]),
        "drain_after_generator_s": (
            round((drained_at - gen_end).total_seconds(), 1) if drained_at else "did not drain in 300 s"
        ),
    }
    print(json.dumps(row, indent=2), flush=True)
    out = result_file()
    row = {k: v for k, v in row.items() if ENGINE == "poll" or k != "engine"}
    new = not out.exists()
    with out.open("a", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(row))
        if new:
            w.writeheader()
        w.writerow(row)
    return row


def result_file() -> Path:
    name = "results" + ("_poll" if ENGINE == "poll" else "") + ("_volume" if VOLUME else "")
    return OUT.with_name(name + ".csv")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rates", type=float, nargs="+", default=[26, 80, 160, 320, 640, 1280, 2560, 5120])
    ap.add_argument("--minutes", type=float, default=3)
    ap.add_argument("--engine", choices=["spark", "poll"], default="spark")
    ap.add_argument(
        "--volume", default="", help="Docker volume name holding landing/ (LANDING_DIR=spark_landing)"
    )
    a = ap.parse_args()
    global ENGINE, VOLUME
    ENGINE, VOLUME = a.engine, a.volume
    if not (ROOT / "event_generator.py").exists():
        sys.exit("run this from the 5B folder")
    TRUTH_DIR.mkdir(parents=True, exist_ok=True)
    (ROOT / "jobs" / "logs").mkdir(parents=True, exist_ok=True)
    for rate in a.rates:
        row = run_step(rate, a.minutes)
        broke = (
            row["drain_after_generator_s"] == "did not drain in 300 s"
            or float(row["latency_p95_s"] or 0) > 30
        )
        ceiling = row["achieved_events_per_s"] < 0.8 * rate
        if broke or ceiling:
            print(f"\nSTOP at {rate:g}/s: " + ("freshness broke" if broke else "generator could not keep up"))
            break
    reset()
    print(f"\nresults -> {result_file()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
