"""Batch layer of the Lambda architecture: exact daily reconciliation.

Reads silver.orders.enriched — the same Delta table the streaming pipeline
appends to (catalog/silver.yaml declares it `format: delta` here; the streaming
side reads it as `delta_stream`) — as a full batch snapshot and recomputes the same
revenue/order_count/avg_basket metrics that gold_sales_realtime_by_segment
(src/streaming_orders.py) computes over sliding windows, but at daily grain,
with no watermark and no late-data cutoff. Whatever the speed layer missed
(events that arrived after their window closed) is included here.
"""

import pyspark.sql.functions as f
from pyspark.sql import DataFrame


def reconcile_daily_sales(orders_enriched: DataFrame, **kwargs) -> DataFrame:
    df = orders_enriched

    return (
        df.groupBy("order_date", "customer_segment", "product_category")
        .agg(
            f.round(f.sum("order_amount"), 2).alias("revenue"),
            f.count("order_id").alias("order_count"),
            f.round(f.avg("order_amount"), 2).alias("avg_basket"),
        )
        .orderBy("order_date", "customer_segment", "product_category")
    )
