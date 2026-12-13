"""SILVER: bronze -> validated, deduplicated events.

Three streaming queries in one app, all reading the bronze Delta table:
  1. clicks_silver : valid clicks, duplicates removed within a 10-minute watermark
  2. orders_silver : valid orders, same rules
  3. dead_letter   : every rejected event -> Kafka topic `events-dlq` with the reason

Watermark (10 minutes): Spark keeps track of the newest event_time it has seen.
Events more than 10 minutes older than that are considered too late and dropped;
this also lets Spark forget old event_ids so dedup state does not grow forever.
"""

import os
import time

from common import KAFKA_BOOTSTRAP, checkpoint_path, get_spark, table_path
from silver_logic import parse, rejected_for_dlq, valid_rows

WATERMARK = "10 minutes"
TRIGGER = f"{os.getenv('TRIGGER_SECONDS', '10')} seconds"

spark = get_spark("silver")
bronze = spark.readStream.format("delta").load(table_path("bronze", "events"))

queries = []
all_rejected = None
for topic in ("clicks", "orders"):
    parsed = parse(bronze, topic)
    clean = (valid_rows(parsed, topic)
             .withWatermark("event_time", WATERMARK)
             .dropDuplicatesWithinWatermark(["event_id"]))
    queries.append(
        clean.writeStream.format("delta")
        .queryName(f"{topic}_silver")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path(f"{topic}_silver"))
        .trigger(processingTime=TRIGGER)
        .start(table_path("silver", topic))
    )
    rej = rejected_for_dlq(parsed)
    all_rejected = rej if all_rejected is None else all_rejected.unionByName(rej)

queries.append(
    all_rejected.writeStream.format("kafka")
    .queryName("dead_letter")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("topic", "events-dlq")
    .option("checkpointLocation", checkpoint_path("dead_letter"))
    .trigger(processingTime=TRIGGER)
    .start()
)

print("Silver started: clicks_silver, orders_silver, dead_letter", flush=True)
seen = {}
while all(q.isActive for q in queries):
    for q in queries:
        p = q.lastProgress
        if p and seen.get(q.name) != p["batchId"]:
            seen[q.name] = p["batchId"]
            wm = p.get("eventTime", {}).get("watermark", "-")
            state = sum(o.get("numRowsTotal", 0) for o in p.get("stateOperators", []))
            dropped = sum(o.get("numRowsDroppedByWatermark", 0) for o in p.get("stateOperators", []))
            print(f"[{q.name}] batch={p['batchId']} in={p['numInputRows']} "
                  f"watermark={wm} state_rows={state} late_dropped={dropped}", flush=True)
    time.sleep(15)
for q in queries:
    if q.exception():
        raise q.exception()
