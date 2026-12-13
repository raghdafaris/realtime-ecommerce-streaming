"""Pure parsing/validation logic for the silver layer (unit-testable)."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (ArrayType, DoubleType, IntegerType, StringType,
                               StructField, StructType)

CLICK_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("customer_id", StringType()),
    StructField("product_id", StringType()),
    StructField("category", StringType()),
    StructField("event_time", StringType()),
])

ITEM_SCHEMA = StructType([
    StructField("product_id", StringType()),
    StructField("category", StringType()),
    StructField("quantity", IntegerType()),
    StructField("unit_price", DoubleType()),
])

ORDER_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("items", ArrayType(ITEM_SCHEMA)),
    StructField("total_amount", DoubleType()),
    StructField("currency", StringType()),
    StructField("event_time", StringType()),
])

SCHEMAS = {"clicks": CLICK_SCHEMA, "orders": ORDER_SCHEMA}


def parse(bronze: DataFrame, topic: str) -> DataFrame:
    """Parse raw JSON for one topic and add `reject_reason` (null = valid)."""
    schema = SCHEMAS[topic]
    parsed = (
        bronze.filter(F.col("topic") == topic)
        .withColumn("e", F.from_json("raw_value", schema))
        .select("topic", "partition", "offset", "kafka_timestamp", "raw_value", "e.*")
        .withColumn("event_time", F.col("event_time").cast("timestamp"))
    )

    reason = (
        F.when(F.col("event_id").isNull(), F.lit("invalid_json"))
        .when(F.col("customer_id").isNull(), F.lit("missing_customer_id"))
        .when(F.col("event_time").isNull(), F.lit("missing_event_time"))
    )
    if topic == "orders":
        reason = (reason
                  .when(F.col("order_id").isNull(), F.lit("missing_order_id"))
                  .when(F.col("total_amount").isNull() | (F.col("total_amount") <= 0),
                        F.lit("invalid_amount")))
    else:
        reason = reason.when(~F.col("event_type").isin("page_view", "add_to_cart"),
                             F.lit("unknown_event_type"))
    return parsed.withColumn("reject_reason", reason)


def valid_rows(parsed: DataFrame, topic: str) -> DataFrame:
    cols = [f.name for f in SCHEMAS[topic].fields]
    return (parsed.filter(F.col("reject_reason").isNull())
            .select(*cols, "kafka_timestamp")
            .withColumn("event_date", F.to_date("event_time"))
            .withColumn("processed_at", F.current_timestamp()))


def rejected_for_dlq(parsed: DataFrame) -> DataFrame:
    """Shape rejected rows as Kafka records for the dead-letter topic."""
    payload = F.to_json(F.struct(
        F.col("reject_reason"), F.col("topic").alias("source_topic"),
        F.col("partition").alias("source_partition"), F.col("offset").alias("source_offset"),
        F.col("raw_value"), F.current_timestamp().alias("rejected_at")))
    return (parsed.filter(F.col("reject_reason").isNotNull())
            .select(F.col("customer_id").alias("key"), payload.alias("value")))
