"""Shared Spark setup: Delta Lake + the Kafka connector."""

import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

KAFKA_BOOTSTRAP = os.getenv("BOOTSTRAP_SERVERS", "kafka:29092")
DATA_DIR = os.getenv("DATA_DIR", "/data")                 # Delta tables
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/checkpoints")
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"


def get_spark(app_name: str) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.jars.ivy", os.getenv("IVY_HOME", "/opt/ivy"))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "1g"))
        .config("spark.sql.shuffle.partitions", "4")   # small machine, small data
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = configure_spark_with_delta_pip(builder, extra_packages=[KAFKA_PACKAGE]).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def table_path(layer: str, name: str) -> str:
    return f"{DATA_DIR}/{layer}/{name}"


def checkpoint_path(name: str) -> str:
    return f"{CHECKPOINT_DIR}/{name}"


def report_progress(query, every_sec: int = 15):
    """Print one readable line per micro-batch while the stream runs."""
    import time
    last_batch = -1
    while query.isActive:
        p = query.lastProgress
        if p and p["batchId"] != last_batch:
            last_batch = p["batchId"]
            offsets = {s["description"]: s.get("endOffset") for s in p["sources"]}
            print(f"[{query.name}] batch={p['batchId']} rows={p['numInputRows']} "
                  f"in/s={p.get('inputRowsPerSecond', 0):.1f} done/s={p.get('processedRowsPerSecond', 0):.1f} "
                  f"end_offsets={offsets}", flush=True)
        time.sleep(every_sec)
    query.awaitTermination()
