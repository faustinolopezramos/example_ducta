"""Streaming transforms for the Redpanda fraud detection medallion example."""

from typing import Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BinaryType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ─── BRONZE ──────────────────────────────────────────────────────────────────

BRONZE_SCHEMA = StructType([
    StructField("key", BinaryType(), True),
    StructField("value", BinaryType(), True),
    StructField("topic", StringType(), True),
    StructField("partition", LongType(), True),
    StructField("offset", LongType(), True),
    StructField("timestamp", TimestampType(), True),
    StructField("timestampType", LongType(), True),
])

def ingest_bronze_events(df: DataFrame, params: Optional[dict] = None) -> DataFrame:
    """Pass-through Kafka → Delta Bronze. Keeps the raw message untransformed.

    The explicit schema cast ensures the output Delta table has a stable schema
    even in the first micro-batch, preventing DELTA_SCHEMA_NOT_SET errors in
    downstream streaming reads.
    """
    return df.select(
        F.col("key"),
        F.col("value"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp"),
        F.col("timestampType"),
    )

# ─── SILVER ──────────────────────────────────────────────────────────────────

def clean_silver_events(df: DataFrame, params: Optional[dict] = None) -> DataFrame:
    """Parse and standardise the raw Bronze events."""
    schema = StructType([
        StructField("event_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("country", StringType(), True),
        StructField("payment_method", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("event_time", TimestampType(), True),
        StructField("source", StringType(), True),
        StructField("device_type", StringType(), True),
        StructField("session_id", StringType(), True),
    ])

    parsed_df = (
        df.withColumn("parsed", F.from_json(F.col("value").cast("string"), schema))
        .select("parsed.*")
    )

    return (
        parsed_df
        .filter(
            F.col("event_id").isNotNull()
            & F.col("amount").isNotNull()
            & F.col("user_id").isNotNull()
        )
        # withWatermark MUST come before dropDuplicates so Spark can manage the
        # deduplication state and purge old records.
        .withWatermark("event_time", "30 seconds")
        .dropDuplicates(["event_id", "event_time"])
        .withColumn("amount", F.col("amount").cast("double"))
        .withColumn("event_time", F.to_timestamp(F.col("event_time")))
        .withColumn("country", F.upper(F.trim(F.col("country"))))
        .withColumn("payment_method", F.lower(F.trim(F.col("payment_method"))))
        .withColumn("event_type", F.lower(F.trim(F.col("event_type"))))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("year", F.year(F.col("event_time")))
        .withColumn("month", F.month(F.col("event_time")))
        .withColumn("day", F.dayofmonth(F.col("event_time")))
    )

# ─── GOLD (Stateful aggregations with sliding windows) ──────────────────────

# How much each extra transaction in the window, and a high-risk country, add to
# the multiplier applied to amount / amount_threshold.
VELOCITY_WEIGHT = 0.2
HIGH_RISK_COUNTRY_WEIGHT = 0.5

def score_fraud_event(df: DataFrame, params: Optional[dict] = None) -> DataFrame:
    """
    Fraud scoring over a 5-minute sliding window.

    Only purchases are transactions. Views and refunds carry an amount too, but a view
    moves no money and a refund returns it, so neither adds to the velocity, the amount
    or the score; a window with no purchase in it has nothing to score and is dropped.

    Features produced:
    - user_tx_count_5m: the user's purchases in the last 5 minutes
    - user_total_amount_5m: the amount of those purchases
    - score: amount / amount_threshold, scaled by velocity and by country risk
    - prediction: 1 if risky (score >= threshold OR velocity > 3 tx per 5 min), else 0
    - risk_level: a qualitative bucket of the score alone (HIGH, MEDIUM, LOW)
    - is_refund: 1 if ANY event in the window is a refund, else 0
    - is_high_risk_country: 1 if ANY event in the window is from a country on the
      risk list, else 0

    The flags look at every event of the window; the descriptive columns (amount,
    country, event_type, ...) are those of the window's largest purchase, so a row can
    show a low-risk `country` and still carry `is_high_risk_country = 1` from another
    event.
    """
    params = params or {}
    amount_threshold = float(params.get("amount_threshold", 150.0))
    high_risk_countries = params.get("high_risk_countries", ["MX", "NG", "RU"])

    # 5-minute sliding window, recomputed every minute. Deterministic aggregates
    # rather than first(), which depends on the order partitions are processed in and
    # is not reproducible.
    #
    # The window's representative transaction is its largest purchase. max() over a struct
    # compares field by field, so amount decides and event_id breaks a tie: the same
    # row wins on every run, and country, event_type... all describe that one
    # transaction. (A max() on each column separately would pick the alphabetically
    # last country and event type, mixing values from different transactions.)
    # The two flags are "any event in the window", so a refund or a high-risk
    # country is not hidden by a larger purchase that is neither.
    is_purchase = F.col("event_type") == "purchase"
    top = F.struct(
        "amount", "event_id", "product_id", "country", "payment_method",
        "event_type", "source", "device_type", "session_id",
    )
    windowed_df = (
        df
        .groupBy(
            F.window(F.col("event_time"), "5 minutes", "1 minute"),
            F.col("user_id"),
        )
        .agg(
            # count/sum/max skip the nulls that when() gives every other event type.
            F.count(F.when(is_purchase, F.col("event_id"))).alias("user_tx_count_5m"),
            F.sum(F.when(is_purchase, F.col("amount"))).alias("user_total_amount_5m"),
            F.max(F.when(is_purchase, top)).alias("largest_tx"),
            F.max("event_time").alias("event_time"),      # the group's most recent event
            F.max(F.when(F.col("event_type") == "refund", 1).otherwise(0)).alias("is_refund"),
            F.max(F.when(F.col("country").isin(high_risk_countries), 1).otherwise(0))
            .alias("is_high_risk_country"),
        )
        .select(
            "window", "user_id", "user_tx_count_5m", "user_total_amount_5m",
            "largest_tx.event_id", "largest_tx.product_id", "largest_tx.amount",
            "largest_tx.country", "largest_tx.payment_method", "largest_tx.event_type",
            "event_time", "largest_tx.source", "largest_tx.device_type",
            "largest_tx.session_id", "is_refund", "is_high_risk_country",
        )
        # A window of views and refunds only: no purchase, no amount to score.
        .filter(F.col("user_tx_count_5m") > 0)
    )

    # Business features
    scored_df = (
        windowed_df
        # Score: the amount over its threshold, scaled up by the user's velocity
        # and by the country risk
        .withColumn("score",
                   (F.col("amount") / F.lit(amount_threshold)) *
                   (1.0
                    + F.col("user_tx_count_5m") * VELOCITY_WEIGHT
                    + F.col("is_high_risk_country") * HIGH_RISK_COUNTRY_WEIGHT))
        # Prediction: alert if score >= 1.0 OR more than 3 transactions in 5 minutes
        .withColumn("prediction",
                   F.when(
                       (F.col("score") >= 1.0) | (F.col("user_tx_count_5m") > 3),
                       1
                   ).otherwise(0))
        # Qualitative risk bucket (from the score alone)
        .withColumn("risk_level",
                   F.when(F.col("score") >= 2.0, "HIGH")
                   .when(F.col("score") >= 1.0, "MEDIUM")
                   .otherwise("LOW"))
    )

    return scored_df

# ─── REGISTRATION ────────────────────────────────────────────────────────────

def register_transforms(registry) -> None:
    """Register the streaming transforms."""
    registry.register("ingest_bronze_events", ingest_bronze_events)
    registry.register("clean_silver_events", clean_silver_events)
    registry.register("score_fraud_event", score_fraud_event)
