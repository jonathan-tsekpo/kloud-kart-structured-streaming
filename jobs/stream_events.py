"""
stream_events.py - Kloud Kart live shopper events: landing folder -> PostgreSQL.

    docker compose exec spark spark-submit /opt/kloudkart/jobs/stream_events.py

Spark watches the landing folder and hands each micro-batch of new lines to
write_batch(). Cleaning is plain Python (kk_clean.py). PostgreSQL does the
duplicate check and the counting, in ONE transaction per batch:

  1. skip the batch if ingest_batches already has its batch_id (a retry)
  2. INSERT events ON CONFLICT (event_id) DO NOTHING RETURNING the new ones
  3. rows the key refused: same fingerprint = harmless copy;
     different fingerprint = event_id_conflict -> quarantine (decision A)
  4. scoreboard += counts of the rows returned in step 2 only
  5. write the batch log row, COMMIT

Connection details come from the PG* environment variables that
docker-compose.yml passes in from .env. No password appears in this file.

DRAFT (Claude, 2026-12-17) for Jonathan to test and explain.
"""
from __future__ import annotations

import datetime as dt
import os
import sys
import time

from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kk_sink  # noqa: E402

LANDING = os.environ.get("LANDING_DIR", "/opt/kloudkart/landing")
CHECKPOINT = os.path.join(os.environ.get("CHECKPOINT_DIR", "/opt/kloudkart/checkpoints"),
                          os.environ.get("KK_QUERY_NAME", "events_v1"))
TRIGGER = os.environ.get("KK_TRIGGER", "5 seconds")
UTC = dt.timezone.utc
os.environ["TZ"] = "UTC"          # collected Spark timestamps are local time: make local = UTC
time.tzset()


PRODUCTS: dict[int, str] = {}


def write_batch(df, batch_id: int) -> None:
    started = dt.datetime.now(UTC)
    rows = df.select("value", "f", "m").collect()
    lines = [(r.value, r.f, r.m.replace(tzinfo=UTC) if r.m.tzinfo is None else r.m)
             for r in rows]
    kk_sink.write_lines(lines, batch_id, PRODUCTS, started)


def main() -> None:
    global PRODUCTS
    PRODUCTS = kk_sink.load_products()
    spark = (SparkSession.builder.appName("kloudkart-live-events")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    print(f"landing={LANDING} checkpoint={CHECKPOINT} trigger={TRIGGER} "
          f"products={len(PRODUCTS)}", flush=True)

    lines = (spark.readStream.format("text")
             .option("pathGlobFilter", "events_*.csv")   # .partial files never match
             .load(LANDING)
             # file name + landing time must be taken here, on the streaming
             # source: inside foreachBatch the hidden _metadata column is gone
             .select("value",
                     F.col("_metadata.file_name").alias("f"),
                     F.col("_metadata.file_modification_time").alias("m")))
    query = (lines.writeStream
             .queryName("kloudkart_events")
             .foreachBatch(write_batch)
             .option("checkpointLocation", CHECKPOINT)
             .trigger(processingTime=TRIGGER)
             .start())
    query.awaitTermination()


if __name__ == "__main__":
    main()
