"""GOLD: silver -> business metrics per minute, ready for a dashboard.

Three streaming aggregations, each upserted (MERGE) into a Delta table:
  sales_per_minute    : orders, revenue, units, average order value
  funnel_per_minute   : page views and add-to-carts (conversion = orders / page views)
  product_sales       : units and revenue per product per minute

Why MERGE (foreachBatch) instead of a plain append:
  A one-minute window keeps changing while late events (up to the 10-minute
  watermark) can still arrive. "update" mode emits the new totals for every
  window that changed; MERGE overwrites that window's row. Re-running a batch
  after a crash writes the same totals again, so the result is idempotent.
"""

import os
import time

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from common import checkpoint_path, get_spark, table_path

WATERMARK = "10 minutes"
WINDOW = "1 minute"
TRIGGER = f"{os.getenv('TRIGGER_SECONDS', '30')} seconds"

spark = get_spark("gold")


def read_silver(name):
    return (spark.readStream.format("delta").load(table_path("silver", name))
            .withWatermark("event_time", WATERMARK))


def upsert_into(table, keys):
    path = table_path("gold", table)

    def write(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        batch_df = batch_df.withColumn("updated_at", F.current_timestamp())
        if not DeltaTable.isDeltaTable(spark, path):
            batch_df.write.format("delta").save(path)
            return
        cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
        (DeltaTable.forPath(spark, path).alias("t")
         .merge(batch_df.alias("s"), cond)
         .whenMatchedUpdateAll()
         .whenNotMatchedInsertAll()
         .execute())
    return write


def start(df, table, keys):
    return (df.writeStream.queryName(table)
            .outputMode("update")
            .foreachBatch(upsert_into(table, keys))
            .option("checkpointLocation", checkpoint_path(f"gold_{table}"))
            .trigger(processingTime=TRIGGER)
            .start())


orders = read_silver("orders").withColumn(
    "units", F.expr("aggregate(items, 0, (acc, x) -> acc + x.quantity)"))
clicks = read_silver("clicks")

sales = (orders.groupBy(F.window("event_time", WINDOW))
         .agg(F.count("*").alias("orders"),
              F.round(F.sum("total_amount"), 2).alias("revenue"),
              F.sum("units").alias("units"))
         .select(F.col("window.start").alias("window_start"),
                 F.col("window.end").alias("window_end"),
                 "orders", "revenue", "units",
                 F.round(F.col("revenue") / F.col("orders"), 2).alias("avg_order_value")))

funnel = (clicks.groupBy(F.window("event_time", WINDOW))
          .agg(F.sum(F.when(F.col("event_type") == "page_view", 1).otherwise(0)).alias("page_views"),
               F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).alias("add_to_carts"))
          .select(F.col("window.start").alias("window_start"),
                  F.col("window.end").alias("window_end"),
                  "page_views", "add_to_carts"))

products = (orders.select("event_time", F.explode("items").alias("i"))
            .groupBy(F.window("event_time", WINDOW), "i.product_id", "i.category")
            .agg(F.sum("i.quantity").alias("units"),
                 F.round(F.sum(F.col("i.quantity") * F.col("i.unit_price")), 2).alias("revenue"))
            .select(F.col("window.start").alias("window_start"),
                    "product_id", "category", "units", "revenue"))

queries = [
    start(sales, "sales_per_minute", ["window_start"]),
    start(funnel, "funnel_per_minute", ["window_start"]),
    start(products, "product_sales", ["window_start", "product_id"]),
]

print("Gold started: sales_per_minute, funnel_per_minute, product_sales", flush=True)
seen = {}
while all(q.isActive for q in queries):
    for q in queries:
        p = q.lastProgress
        if p and seen.get(q.name) != p["batchId"]:
            seen[q.name] = p["batchId"]
            ops = p.get("stateOperators", [])
            print(f"[{q.name}] batch={p['batchId']} in={p['numInputRows']} "
                  f"windows_updated={sum(o.get('numRowsUpdated', 0) for o in ops)} "
                  f"state_rows={sum(o.get('numRowsTotal', 0) for o in ops)} "
                  f"took={p.get('durationMs', {}).get('triggerExecution', 0) / 1000:.1f}s", flush=True)
    time.sleep(15)
for q in queries:
    if q.exception():
        raise q.exception()
