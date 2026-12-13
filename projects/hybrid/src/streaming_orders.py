"""Streaming transforms for the hybrid order-enrichment lakehouse.

Ducta calls every function here as fn(df, params) — see
ducta/stream/query_manager.py:_call_transform_function. The stream-static join
below names its static side in pipelines/orders.realtime_stream.yaml
(`lookups: {customers: silver.dimensions.customers, ...}`): each arrives in
`params` as {dataset, format, path} and `ducta.stream.read_lookup` reads it.
"""

from typing import Optional

from ducta.stream import read_lookup
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BinaryType,
    DoubleType,
    IntegerType,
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


def ingest_bronze_orders(df: DataFrame, params: Optional[dict] = None) -> DataFrame:
    """Pass-through Kafka -> Delta Bronze. The JSON payload stays an opaque
    `value` blob here; Bronze's job is only to record what the broker sent.
    """
    return df.select(
        F.col("key"), F.col("value"), F.col("topic"),
        F.col("partition"), F.col("offset"),
        F.col("timestamp"), F.col("timestampType"),
    )


# ─── SILVER — the stream-static enrichment join ─────────────────────────────

ORDER_EVENT_SCHEMA = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("order_time", TimestampType(), True),
    StructField("channel", StringType(), True),
    StructField("payment_method", StringType(), True),
])


def enrich_orders_stream_static_join(df: DataFrame, params: Optional[dict] = None) -> DataFrame:
    """Parse the order stream, dedup it, and enrich it against the Silver
    dimension tables — the mechanism that makes this pipeline "hybrid".

    `df` is the live Kafka-backed stream (via Bronze). `params["customers"]` /
    `params["products"]` are the node's lookups — silver.dimensions.customers /
    silver.dimensions.products, two Delta tables written entirely by BATCH
    pipelines (`depends_on: [bronze.dimensions]` in pipelines/silver.dimensions.yaml);
    the catalog gives their format and path.

    Why they are read here, on every call, not once: Spark's Structured Streaming engine treats a static
    DataFrame joined against a streaming one as a "stream-static join" and
    literally reopens it as of the latest committed Delta version at the
    start of *every* micro-batch (this is documented Spark behaviour, not a
    Ducta feature) — deliberately not cached here so that re-running
    silver.dimensions with corrected customer/product data is picked up by
    the already-running stream on its next trigger, no restart required.
    The cost is one small Delta read per micro-batch; both dimension tables
    are tiny (hundreds of rows), so it's broadcast-joined and cheap.
    """
    params = params or {}
    customers_path = (params.get("customers") or {}).get("path")
    products_path = (params.get("products") or {}).get("path")
    if not customers_path or not products_path:
        raise ValueError(
            "enrich_orders_stream_static_join needs the lookups customers and products "
            "(stream: {lookups: ...} in pipelines/orders.realtime_stream.yaml)."
        )

    spark = df.sparkSession
    customers = read_lookup(spark, params["customers"]).select(
        F.col("customer_id"),
        F.col("segment").alias("customer_segment"),
        F.col("country").alias("customer_country"),
    )
    products = read_lookup(spark, params["products"]).select(
        F.col("product_id"),
        F.col("category").alias("product_category"),
        F.col("product_name"),
    )

    parsed = (
        df.withColumn("parsed", F.from_json(F.col("value").cast("string"), ORDER_EVENT_SCHEMA))
        .select("parsed.*")
        .withColumnRenamed("order_time", "event_time")
    )

    deduped = (
        parsed
        .filter(
            F.col("order_id").isNotNull()
            & F.col("customer_id").isNotNull()
            & F.col("product_id").isNotNull()
        )
        # withWatermark before dropDuplicates so Spark can bound the
        # deduplication state and eventually evict old keys.
        .withWatermark("event_time", "30 seconds")
        .dropDuplicates(["order_id", "event_time"])
        .withColumn("order_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
        .withColumn("order_date", F.to_date(F.col("event_time")))
    )

    # Left outer, not inner: an order for a customer_id/product_id outside
    # the seed ranges (or a dimension row deleted after the fact) should
    # still land in Silver — as a visibly unenriched row — rather than being
    # silently dropped. In this demo's generator, ranges are aligned on
    # purpose (see config.yml) so matches are the norm, not the exception.
    enriched = (
        deduped
        .join(F.broadcast(customers), on="customer_id", how="left")
        .join(F.broadcast(products), on="product_id", how="left")
    )

    return enriched.select(
        "order_id", "customer_id", "product_id", "quantity", "unit_price",
        "order_amount", "event_time", "order_date", "channel", "payment_method",
        "customer_segment", "customer_country", "product_category", "product_name",
    )


# ─── GOLD (speed layer) — sliding-window aggregation ────────────────────────

def aggregate_sales_realtime(df: DataFrame, params: Optional[dict] = None) -> DataFrame:
    """5-minute sliding window (recomputed every 1 minute) over the enriched
    order stream, grouped by customer_segment + product_category.

    Deliberately the *speed* half of the Lambda picture: it prioritizes
    availability over perfect accuracy — an order that arrives more than 30s
    (Silver's watermark) + late past a window's close is simply excluded, and
    a customer whose Bronze row hadn't landed yet during this window's trigger
    contributes nothing. gold.sales_daily_reconciled (src/gold_batch.py)
    recomputes the same grouping from a full batch snapshot to correct for
    that — comparing the two for the same day/segment/category is the point.
    """
    windowed = (
        df.groupBy(
            F.window(F.col("event_time"), "5 minutes", "1 minute"),
            F.col("customer_segment"),
            F.col("product_category"),
        )
        .agg(
            F.round(F.sum("order_amount"), 2).alias("revenue"),
            F.count("order_id").alias("order_count"),
            F.round(F.avg("order_amount"), 2).alias("avg_basket"),
        )
    )

    # Flatten the window struct into plain columns — easier for a dashboard
    # (or gold.sales_daily_reconciled's README comparison) to query directly
    # instead of reaching into a nested "window.start"/"window.end" struct.
    return windowed.select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        F.col("customer_segment"),
        F.col("product_category"),
        F.col("revenue"),
        F.col("order_count"),
        F.col("avg_basket"),
    )


# ─── REGISTRATION ────────────────────────────────────────────────────────────

def register_transforms(registry) -> None:
    """Register the streaming transforms (Ducta calls this when it imports the module)."""
    registry.register("ingest_bronze_orders", ingest_bronze_orders)
    registry.register("enrich_orders_stream_static_join", enrich_orders_stream_static_join)
    registry.register("aggregate_sales_realtime", aggregate_sales_realtime)
