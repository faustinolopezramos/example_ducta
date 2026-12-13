"""Bronze/Silver dimension nodes — customers and products.

Bronze here is intentionally the same shape as the streaming project's Bronze:
pass the raw rows through untouched. The only reason Ducta doesn't need
`kind: ingest` for this is that these are flat files, not JDBC — the
*reading* is still fully declarative, done by Ducta's CSVReader against
catalog/seed.yaml before either function below is ever called.
"""

import pyspark.sql.functions as f
from pyspark.sql import DataFrame, Window

# ─── BRONZE ──────────────────────────────────────────────────────────────────


def ingest_customers(customers_raw: DataFrame, **kwargs) -> DataFrame:
    return customers_raw


def ingest_products(products_raw: DataFrame, **kwargs) -> DataFrame:
    return products_raw


# ─── SILVER ──────────────────────────────────────────────────────────────────

# A list, not a tuple: PySpark's Column.isin(*cols) only auto-unpacks a
# single list/set argument, not a tuple — passing a tuple here made Spark
# try to build a literal for the whole ArrayList instead of an IN clause.
VALID_SEGMENTS = ["VIP", "regular", "nuevo"]


def clean_customers(customers: DataFrame, **kwargs) -> DataFrame:
    """Dedup by latest signup_date, validate segment, normalize country."""
    df = (
        customers.withColumn("customer_id", f.col("customer_id").cast("int"))
        .withColumn("customer_name", f.trim(f.col("customer_name")))
        .withColumn("segment", f.trim(f.col("segment")))
        .withColumn("country", f.upper(f.trim(f.col("country"))))
        .withColumn("signup_date", f.to_date(f.col("signup_date")))
    )

    # seed_data/customers.csv intentionally ships a few repeated customer_ids
    # (a later signup_date "correction") — keep the most recent row per id
    # rather than an arbitrary one, the same intent as an upsert would have.
    latest_per_customer = Window.partitionBy("customer_id").orderBy(f.col("signup_date").desc())
    df = (
        df.withColumn("_rank", f.row_number().over(latest_per_customer))
        .filter(f.col("_rank") == 1)
        .drop("_rank")
    )

    df = df.filter(f.col("segment").isin(VALID_SEGMENTS))
    df = df.filter(f.col("customer_id").isNotNull() & f.col("country").isNotNull())

    return df


def clean_products(products: DataFrame, **kwargs) -> DataFrame:
    """Dedup, normalize category, drop rows with a non-positive base_price."""
    df = (
        products.dropDuplicates(["product_id"])
        .withColumn("product_id", f.col("product_id").cast("int"))
        .withColumn("product_name", f.trim(f.col("product_name")))
        .withColumn("category", f.lower(f.trim(f.col("category"))))
        .withColumn("base_price", f.col("base_price").cast("double"))
    )

    df = df.filter(
        f.col("product_id").isNotNull()
        & f.col("category").isNotNull()
        & (f.col("base_price") > 0)
    )

    return df
