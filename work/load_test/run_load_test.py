"""
run_load_test.py - repeatable load test for the 5B pipeline.

Run on your machine (not in a container), with the compose stack up. The script finds the
repository from its own location, so it can be started from any folder:

    python work/load_test/run_load_test.py --volume resourcesmodule5b_spark_landing
        -> work/load_test/results_volume.csv
    python work/load_test/run_load_test.py --engine poll --volume resourcesmodule5b_spark_landing
        -> work/load_test/results_poll_volume.csv
    python work/load_test/run_load_test.py
        (landing in the bind-mounted ./landing folder)  -> work/load_test/results.csv
    python work/load_test/run_load_test.py --engine poll -> work/load_test/results_poll.csv

--volume: landing lives in that Docker volume (LANDING_DIR=spark_landing in .env); the generator
then runs in its own short-lived container from the Spark image, so it does not use the Spark
container's 2 CPUs. --engine poll runs the plain-Python poller (jobs/poll_events.py; needs sql/003).
--out writes to another CSV, and names that step's answer key and log after it too, so a trial
leaves the published results, answer keys and logs untouched.

For each step (asked-for events per second) it:
  1. resets: stops the job and waits until it has exited, empties landing/, deletes the
     checkpoint, truncates the tables (the generator re-uses event ids on every run, so steps
     must not see each other's data)
  2. starts the job in the background and waits for its "ready:" line (first trigger done)
  3. runs event_generator.py --rate N for --minutes, with an answer key (truth/load/rate_N.json)
  4. waits until the job has read every row of the answer key and its counts stop changing
  5. reads ingest_batches and records, per step: asked rate, achieved rate, landed->queryable
     median / p95 / max, batches over 30 s, drain time, rows read vs answer key, and the Spark
     container's CPU / memory limits
Stops after the first step where freshness breaks (p95 > 30 s, p95 missing, or the job can't
drain) or the generator can't reach 80% of the asked rate. The tables of the last step are kept
for inspection; --reset-after empties them at the end, and only if every step succeeded.

No password is read or printed: psql runs inside the db container.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import shutil
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]  # work/load_test/run_load_test.py -> repository root
LANDING = ROOT / "landing"
CHECKPOINT = ROOT / "checkpoints" / "events_v1"
TRUTH_DIR = ROOT / "truth" / "load"
RESULTS_DIR = ROOT / "work" / "load_test"
JOB = "/opt/kloudkart/jobs/stream_events.py"
POLLER = "/opt/kloudkart/jobs/poll_events.py"
DEFAULT_RATES = [26, 160, 640, 1280, 2560]  # the steps in README.md and latency_report.md
FIELD_SEP = "\x1f"  # psql field separator: the ASCII unit separator cannot occur in the data
STOP_TIMEOUT_S = 30
START_TIMEOUT_S = 120
DRAIN_TIMEOUT_S = 300
POLL_S = 3


@dataclass(frozen=True)
class Setup:
    engine: str  # "spark" or "poll"
    volume: str  # Docker volume holding landing/, or "" for the ./landing bind mount
    out: Path  # results CSV
    prefix: str = ""  # with --out: "<out stem>_", put before each step's answer key and log name


class StepFailed(Exception):
    """A step could not be measured; the run stops and keeps the tables for inspection."""


def run_cmd(args: list[str], check: bool = False) -> subprocess.CompletedProcess:
    proc = subprocess.run(args, capture_output=True, text=True, check=False)
    if check and proc.returncode != 0:
        raise StepFailed(f"command failed: {' '.join(args)}\n{proc.stderr}")
    return proc


def psql(sql: str) -> list[list[str]]:
    proc = run_cmd(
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
            FIELD_SEP,
            "-c",
            sql,
        ],
        check=True,
    )
    return [line.split(FIELD_SEP) for line in proc.stdout.strip().splitlines() if line]


def check_stack() -> None:
    """The db and spark services must be running before any step resets anything."""
    running = run_cmd(
        ["docker", "compose", "ps", "--services", "--status", "running"], check=True
    ).stdout.split()
    missing = [svc for svc in ("db", "spark") if svc not in running]
    if missing:
        raise StepFailed(
            f"compose services not running: {', '.join(missing)} (start them: python run_all.py)"
        )
    if not (ROOT / "event_generator.py").exists():
        raise StepFailed(f"event_generator.py not found in {ROOT}")


def spark_container() -> str:
    return run_cmd(["docker", "compose", "ps", "-q", "spark"], check=True).stdout.strip()


def container_limits() -> tuple[str, str]:
    fmt = "{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}"
    nano_cpus, mem_bytes = run_cmd(
        ["docker", "inspect", spark_container(), "--format", fmt], check=True
    ).stdout.split()
    cpus = str(int(nano_cpus) / 1e9) if nano_cpus != "0" else "unlimited"
    mem = f"{int(mem_bytes) / 2**30:.1f} GiB" if mem_bytes != "0" else "unlimited"
    return cpus, mem


def spark_image() -> str:
    """The image the running Spark service uses: compose is the one place the tag is pinned."""
    return run_cmd(
        ["docker", "inspect", spark_container(), "--format", "{{.Config.Image}}"], check=True
    ).stdout.strip()


def job_running() -> bool:
    return run_cmd(["docker", "compose", "exec", "-T", "spark", "pgrep", "-f", "_events.py"]).returncode == 0


def stop_job() -> None:
    run_cmd(["docker", "compose", "exec", "-T", "spark", "pkill", "-f", "_events.py"])
    deadline = time.time() + STOP_TIMEOUT_S
    while job_running():
        if time.time() > deadline:
            raise StepFailed(f"the job was still running {STOP_TIMEOUT_S} s after pkill; stop it by hand")
        time.sleep(1)


def reset(setup: Setup) -> None:
    stop_job()  # truncating while the job still writes would leave a half-reset state
    if setup.volume:
        run_cmd(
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
        for landed in LANDING.glob("events_*.csv"):
            landed.unlink()
    if CHECKPOINT.exists():
        shutil.rmtree(CHECKPOINT)
    tables = "shopper_events, shopper_events_quarantine, category_scoreboard, ingest_batches"
    psql(f"TRUNCATE {tables}" + (", processed_files" if setup.engine == "poll" else ""))


def start_job(setup: Setup, tag: str) -> None:
    """Start the job and wait for its 'ready:' line (both engines print it once the first check is done)."""
    cmd = f"python3 {POLLER}" if setup.engine == "poll" else f"spark-submit {JOB}"
    log = ROOT / "jobs" / "logs" / f"{tag}.log"
    if log.exists():
        log.unlink()
    run_cmd(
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
    deadline = time.time() + START_TIMEOUT_S
    while time.time() < deadline:
        if log.exists() and "ready:" in log.read_text(errors="replace"):
            return
        time.sleep(1)
    raise StepFailed(f"job did not report ready within {START_TIMEOUT_S} s - read jobs/logs/{tag}.log")


def run_generator(setup: Setup, rate: float, minutes: float, truth_file: Path) -> None:
    feed = ["event_generator.py", "--cohort", "cohort_1", "--rate", str(rate), "--minutes", str(minutes)]
    if setup.volume:
        run_cmd(
            [
                "docker",
                "run",
                "--rm",
                "-v",
                f"{setup.volume}:/opt/kloudkart/landing",
                "-v",
                f"{ROOT}:/w",
                "-w",
                "/w",
                "--entrypoint",
                "python3",
                spark_image(),
                *feed,
                "--out",
                "/opt/kloudkart/landing",
                "--emit-truth",
                truth_file.relative_to(ROOT).as_posix(),
            ],
            check=True,
        )
    else:
        run_cmd(
            [
                sys.executable,
                str(ROOT / feed[0]),
                *feed[1:],
                "--out",
                str(LANDING),
                "--emit-truth",
                str(truth_file),
            ],
            check=True,
        )


def batch_counts() -> tuple[int, int, int, int]:
    """rows read, inserted, duplicate, quarantined, summed over all batches."""
    row = psql(
        "SELECT coalesce(sum(rows_read),0), coalesce(sum(rows_inserted),0), "
        "coalesce(sum(rows_duplicate),0), coalesce(sum(rows_quarantined),0) FROM ingest_batches"
    )[0]
    return tuple(int(v) for v in row)


def wait_for_drain(expected_rows: int) -> dt.datetime | None:
    """Drained = every answer-key row read, and every count unchanged over one more poll."""
    deadline, previous = time.time() + DRAIN_TIMEOUT_S, None
    while time.time() < deadline:
        counts = batch_counts()
        if counts[0] >= expected_rows and counts == previous:
            return dt.datetime.now(dt.timezone.utc)
        previous = counts
        time.sleep(POLL_S)
    return None


def run_step(setup: Setup, rate: float, minutes: float) -> dict:
    tag = f"{setup.prefix}load_{setup.engine}{'_vol' if setup.volume else ''}_{int(rate)}"
    truth_file = TRUTH_DIR / f"{setup.prefix}rate_{int(rate)}.json"
    print(f"\n=== step: {rate:g} events/s for {minutes:g} min ===", flush=True)
    reset(setup)
    start_job(setup, tag)
    gen_start = dt.datetime.now(dt.timezone.utc)
    run_generator(setup, rate, minutes, truth_file)
    gen_end = dt.datetime.now(dt.timezone.utc)
    truth = json.loads(truth_file.read_text())
    if not truth.get("rows"):
        raise StepFailed(f"answer key {truth_file.name} holds no rows")
    # achieved rate = rows in the answer key / generator run time measured here (in volume mode
    # this includes the generator container's start-up, so it errs low, never high)
    achieved = round(truth["rows"] / max((gen_end - gen_start).total_seconds(), 1e-9), 1)

    drained_at = wait_for_drain(truth["rows"])
    stats = psql("""
      SELECT count(*), coalesce(sum(rows_read),0), coalesce(sum(files),0),
        round(percentile_cont(0.5)  WITHIN GROUP (ORDER BY lat)::numeric, 1),
        round(percentile_cont(0.95) WITHIN GROUP (ORDER BY lat)::numeric, 1),
        round(max(lat)::numeric, 1), count(*) FILTER (WHERE lat > 30),
        round(avg(files)::numeric, 1)
      FROM (SELECT *, extract(epoch FROM committed_at - oldest_file_landed) AS lat
            FROM ingest_batches) b""")[0]
    cpus, mem = container_limits()
    row = {
        "engine": setup.engine,
        "measured_at_utc": gen_start.strftime("%Y-%m-%d %H:%M:%S"),
        "spark_cpus": cpus,
        "spark_memory": mem,
        "landing": f"Docker volume {setup.volume}" if setup.volume else f"bind-mounted folder {LANDING}",
        "asked_events_per_s": rate,
        "achieved_events_per_s": achieved,
        "minutes": minutes,
        "truth_files": truth["batches"],
        "truth_rows": truth["rows"],
        "batches": int(stats[0]),
        "rows_read": int(stats[1]),
        "files_read": int(stats[2]),
        "files_per_batch_avg": stats[7],
        "latency_median_s": stats[3],
        "latency_p95_s": stats[4],  # empty when no batch committed: counted as broken in main()
        "latency_max_s": stats[5],
        "batches_over_30s": int(stats[6]),
        "drain_after_generator_s": (
            round((drained_at - gen_end).total_seconds(), 1)
            if drained_at
            else f"did not drain in {DRAIN_TIMEOUT_S} s"
        ),
    }
    print(json.dumps(row, indent=2), flush=True)
    # the Spark CSVs were started before the poller existed and have no engine column; it is kept
    # out of them so every row of an existing file has the same columns as its header
    if setup.engine != "poll":
        row.pop("engine")
    new_file = not setup.out.exists()
    with setup.out.open("a", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(row))
        if new_file:
            writer.writeheader()
        writer.writerow(row)
    return row


def default_out(engine: str, volume: str) -> Path:
    name = "results" + ("_poll" if engine == "poll" else "") + ("_volume" if volume else "")
    return RESULTS_DIR / f"{name}.csv"


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--rates", type=float, nargs="+", default=DEFAULT_RATES)
    parser.add_argument("--minutes", type=float, default=3)
    parser.add_argument("--engine", choices=["spark", "poll"], default="spark")
    parser.add_argument(
        "--volume", default="", help="Docker volume name holding landing/ (LANDING_DIR=spark_landing)"
    )
    parser.add_argument(
        "--out", type=Path, help="results CSV (default: work/load_test/results*.csv, see above)"
    )
    parser.add_argument(
        "--reset-after", action="store_true", help="empty the tables at the end if every step succeeded"
    )
    args = parser.parse_args()
    out = (args.out or default_out(args.engine, args.volume)).resolve()
    setup = Setup(args.engine, args.volume, out, f"{out.stem}_" if args.out else "")

    try:
        check_stack()
        TRUTH_DIR.mkdir(parents=True, exist_ok=True)
        (ROOT / "jobs" / "logs").mkdir(parents=True, exist_ok=True)
        for rate in args.rates:
            row = run_step(setup, rate, args.minutes)
            p95 = row["latency_p95_s"]
            broke = (
                not isinstance(row["drain_after_generator_s"], float) or p95 in ("", None) or float(p95) > 30
            )
            ceiling = row["achieved_events_per_s"] < 0.8 * rate
            if broke or ceiling:
                why = (
                    "freshness broke (p95 over 30 s, missing, or no drain)"
                    if broke
                    else "generator could not keep up"
                )
                print(f"\nSTOP at {rate:g}/s: {why}")
                break
    except StepFailed as err:
        print(f"\nFAILED: {err}\nTables and logs are kept for inspection.", file=sys.stderr)
        return 1
    if args.reset_after:
        reset(setup)
    print(f"\nresults -> {setup.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
