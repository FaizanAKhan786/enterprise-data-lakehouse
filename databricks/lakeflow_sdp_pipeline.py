"""Deployable Lakeflow Spark Declarative Pipelines (DLT) medallion example.

Intended for execution inside an Azure Databricks Lakeflow Declarative Pipelines
runtime (`dlt` / `pyspark.pipelines`). Kept decoupled from local PySpark unit runs.
"""

from __future__ import annotations

try:
    import dlt  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover - outside Databricks runtime
    dlt = None

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

if dlt is not None:

    @dlt.table(
        name="bronze_orders_raw",
        comment="Raw order events ingested incrementally via Databricks Auto Loader.",
        table_properties={"quality": "bronze", "delta.enableChangeDataFeed": "true"},
    )
    def bronze_orders_raw() -> DataFrame:
        return (
            spark.readStream.format("cloudFiles")  # type: ignore[name-defined]  # noqa: F821
            .option("cloudFiles.format", "parquet")
            .option("cloudFiles.schemaLocation", "abfss://lakehouse@acct.dfs.core.windows.net/_schemas/orders")
            .load("abfss://lakehouse@acct.dfs.core.windows.net/raw/orders")
            .withColumn("_bronze_loaded_at", F.current_timestamp())
        )

    @dlt.table(
        name="silver_orders_clean",
        comment="Validated, typed, deduplicated retail orders.",
        table_properties={"quality": "silver", "delta.enableChangeDataFeed": "true"},
    )
    @dlt.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
    @dlt.expect_or_drop("non_negative_total", "total_amount >= 0")
    def silver_orders_clean() -> DataFrame:
        return (
            dlt.read_stream("bronze_orders_raw")
            .withColumn("order_status", F.lower(F.trim(F.col("order_status"))))
            .withColumn("total_amount", F.col("total_amount").cast(DecimalType(12, 2)))
            .withColumn("order_date", F.to_date(F.col("order_timestamp")))
        )

    @dlt.table(
        name="gold_daily_orders_live",
        comment="Aggregated daily revenue by channel and order status.",
        table_properties={"quality": "gold"},
    )
    def gold_daily_orders_live() -> DataFrame:
        return (
            dlt.read("silver_orders_clean")
            .groupBy("order_date", "order_channel", "order_status")
            .agg(
                F.count("order_id").alias("order_count"),
                F.sum("total_amount").cast(DecimalType(14, 2)).alias("total_revenue"),
            )
        )
