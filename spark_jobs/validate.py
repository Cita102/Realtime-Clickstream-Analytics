"""Parse Kafka values with an explicit schema and assign a quarantine reason (None = valid).

Rules = clickstream/rules.py reject_reason (the ground truth), applied in the same order, plus two
Spark-side rules the offline data never triggers: INVALID_JSON and TIME_STAMP_OUT_OF_RANGE.
"""
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

VIEW = "view_product_detail"
MAX_AGE_S = 7 * 24 * 3600     # older than 7 days before the Kafka timestamp
MAX_FUTURE_S = 5 * 60          # more than 5 min after the Kafka timestamp

EVENT_SCHEMA = StructType([
    StructField("id", StringType()), StructField("api_version", StringType()),
    StructField("collection", StringType()), StructField("current_url", StringType()),
    StructField("device_id", StringType()), StructField("email", StringType()),
    StructField("ip", StringType()), StructField("local_time", StringType()),
    StructField("option", StringType()),          # raw JSON text: array in some events, object in others
    StructField("product_id", StringType()),      # JSON numbers become their text ("104414")
    StructField("referrer_url", StringType()), StructField("store_id", StringType()),
    StructField("time_stamp", LongType()),        # unix seconds; event time, never local_time
    StructField("user_agent", StringType()),
    StructField("_corrupt_record", StringType()),
])


def parse(kafka_df):
    """Kafka rows -> one row per message: Kafka metadata, raw value, parsed fields (struct `e`)."""
    return (kafka_df
            .select(F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
                    F.col("timestamp").alias("kafka_ts"), F.col("key").cast("string").alias("kafka_key"),
                    F.col("value").cast("string").alias("raw_value"))
            .withColumn("e", F.from_json("raw_value", EVENT_SCHEMA,
                                         {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"})))


def with_reason(parsed_df):
    """Add `reason` (quarantine code or NULL) and `event_ts`. Order of checks = rules.reject_reason."""
    e = F.col("e")
    is_view = e["collection"] == F.lit(VIEW)
    pid = e["product_id"]
    ts = e["time_stamp"]
    kafka_s = F.col("kafka_ts").cast("long")
    reason = (F.when(F.col("raw_value").isNull() | e.isNull() | e["_corrupt_record"].isNotNull(), "INVALID_JSON")
              .when(e["id"].isNull() | (F.trim(e["id"]) == ""), "MISSING_ID")
              .when(ts.isNull(), "MISSING_TIME_STAMP")
              # relative to the Kafka timestamp, not wall clock: re-processing old offsets gives the same answer
              .when((ts < kafka_s - MAX_AGE_S) | (ts > kafka_s + MAX_FUTURE_S), "TIME_STAMP_OUT_OF_RANGE")
              .when(is_view & (pid.isNull() | (pid == "")), "MISSING_PRODUCT_ID")
              .when(is_view & ~pid.rlike("^[0-9]+$"), "NON_NUMERIC_PRODUCT_ID"))
    return (parsed_df.withColumn("reason", reason)
            .withColumn("event_ts", F.when(F.col("reason").isNull(), ts.cast("timestamp"))))
