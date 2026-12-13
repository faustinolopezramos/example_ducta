"""Transforms for `orders.hybrid_enrichment` — Ducta's `type: hybrid` pipeline.

This module exists to demonstrate the one cross-type dependency direction that
Ducta actually supports, next to the one it does not.

`pipelines/gold.batch_reconciliation.yaml` explains why it is deliberately
*not* declared with `depends_on: [orders.realtime_stream]`: a streaming
pipeline never reaches a completed state, so nothing at the pipeline level can
wait for one. That reasoning is correct, and it is about the *pipeline* level.

`type: hybrid` is the other direction, inside a single pipeline: Ducta runs the
batch nodes to completion first (through the full batch engine — parallelism,
retries, quality gates), mirrors their outcome, and only then starts the
streaming queries. So a *streaming node* may depend on a *batch node*, because
by the time the streaming phase begins the batch phase is done.

That is what `hybrid_orders_enriched_from_files` does: it declares
`after: [hybrid.clean_customers, hybrid.clean_products]`, and the
dimensions it joins against are guaranteed to exist when its query starts.

Deliberately sourced from `seed_data/orders_events/*.json` rather than Kafka, so
this pipeline runs with no Docker and no broker — the point being demonstrated
is the batch→streaming handoff, not the transport.
"""

from typing import Optional

from loguru import logger
from ducta.stream import read_lookup
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def enrich_orders_from_dimensions(df: DataFrame, params: Optional[dict] = None) -> DataFrame:
    """Stream-static join: attach customer segment and product category.

    The static sides are read *inside* the transform rather than passed in,
    which is what makes this a stream-static join: Spark re-reads them on every
    micro-batch, so a dimension refreshed by a later batch run is picked up
    without restarting the query.

    The batch phase of this hybrid pipeline is what guarantees they exist at
    all. Run the streaming nodes on their own and this read fails on a missing
    path — that dependency is the whole point of the pipeline being `hybrid`.
    """
    params = params or {}
    spark = df.sparkSession

    customers_path = params.get("customers", {}).get("path")
    products_path = params.get("products", {}).get("path")
    if not customers_path or not products_path:
        raise ValueError(
            "enrich_orders_from_dimensions needs the lookups customers and products — "
            "the Silver dimensions written by the batch phase "
            "(stream: {lookups: ...} in pipelines/orders.hybrid_enrichment.yaml)."
        )

    customers = read_lookup(spark, params["customers"]).select(
        F.col("customer_id"),
        F.col("segment").alias("customer_segment"),
        F.col("country").alias("customer_country"),
    )
    products = read_lookup(spark, params["products"]).select(
        F.col("product_id"),
        F.col("category").alias("product_category"),
    )

    enriched = (
        df.withColumn("order_ts", F.to_timestamp("order_time"))
        .withColumn("amount", F.col("quantity") * F.col("unit_price"))
        .join(customers, on="customer_id", how="left")
        .join(products, on="product_id", how="left")
        .withColumn("enriched_at", F.current_timestamp())
    )

    logger.info(
        "hybrid: enriching orders against dimensions written by this run's batch phase"
    )
    return enriched


def register_transforms(registry) -> None:
    """Called by Ducta before the streaming phase starts."""
    registry.register("enrich_orders_from_dimensions", enrich_orders_from_dimensions)
    logger.info("Registered hybrid transforms: enrich_orders_from_dimensions")
