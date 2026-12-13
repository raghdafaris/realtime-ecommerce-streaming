"""BRONZE: Kafka -> Delta, exactly as received.

Reads the `clicks` and `orders` topics and appends every Kafka record to one
Delta table, unchanged (value kept as raw text). Nothing is parsed or dropped
here, so bronze is the full, replayable history.

The checkpoint folder stores which Kafka offsets were already written. If this
job crashes and restarts, it continues from there: no lost and no duplicated
records in bronze (exactly-once, thanks to checkpoint + Delta transactions).
"""

from pyspark.sql import functions as F

from common import KAFKA_BOOTSTRAP, checkpoint_path, get_spark, report_progress, table_path

spark = get_spark("bronze")

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", "clicks,orders")
    .option("startingOffsets", "earliest")      # only used on the very first run
    .option("maxOffsetsPerTrigger", 20000)      # cap each micro-batch
    .load()
)

bronze = raw.select(
    F.col("topic"),
    F.col("partition"),
    F.col("offset"),
    F.col("timestamp").alias("kafka_timestamp"),
    F.col("key").cast("string").alias("customer_id"),
    F.col("value").cast("string").alias("raw_value"),
    F.current_timestamp().alias("ingested_at"),
)

query = (
    bronze.writeStream.format("delta")
    .queryName("bronze_events")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path("bronze_events"))
    .partitionBy("topic")
    .trigger(processingTime="10 seconds")
    .start(table_path("bronze", "events"))
)

print("Bronze stream started: clicks,orders -> /data/bronze/events", flush=True)
report_progress(query)
