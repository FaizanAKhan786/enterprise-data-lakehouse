"""Gold Delta Lake analytics aggregation job.

Builds business-ready Delta tables from Silver entities:
- `daily_orders`: daily channel/status order volume and revenue KPIs
- `revenue_summary`: monthly country revenue reconciled with captured/refunded payments
- `customer_lifetime_value`: customer 360 LTV, order frequency, and event engagement
- `product_sales`: SKU/category revenue, units sold, and gross profit metrics
- `monthly_revenue`: monthly gross/net revenue and MoM growth
- `retention_cohorts`: customer signup month cohort retention and cumulative spend
- `profitability_summary`: category/brand revenue, COGS, and margin contribution
- `regional_sales`: country/channel breakdown
- `refund_rates`: order cancellation and refund ratios
- `payment_reconciliation`: order-level payment variance audit summary
"""

from __future__ import annotations

import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from config import get_logger

AGG_MONEY = DecimalType(14, 2)
AVG_MONEY = DecimalType(12, 2)


@dataclass(frozen=True)
class GoldTableResult:
    """Telemetry for a single Gold Delta table build."""

    table_name: str
    delta_path: str
    row_count: int
    delta_version: int
    elapsed_ms: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _active_only(df: DataFrame) -> DataFrame:
    if "is_deleted" in df.columns:
        return df.filter(F.coalesce(F.col("is_deleted"), F.lit(False)) == F.lit(False))
    return df


def _write_gold_delta(
    spark: SparkSession,
    df: DataFrame,
    target_path: Path,
    partition_col: str | None = None,
) -> tuple[int, int]:
    target_path.parent.mkdir(parents=True, exist_ok=True)
    target_str = str(target_path)
    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if partition_col:
        writer = writer.partitionBy(partition_col)
    writer.save(target_str)

    tbl = DeltaTable.forPath(spark, target_str)
    count = tbl.toDF().count()
    version = int(tbl.history(1).select("version").collect()[0]["version"])
    return count, version


def build_daily_orders(orders: DataFrame) -> DataFrame:
    active_orders = _active_only(orders)
    return (
        active_orders.groupBy("order_date", "order_channel", "order_status")
        .agg(
            F.count("order_id").alias("order_count"),
            F.countDistinct("customer_id").alias("unique_customers"),
            F.sum("subtotal_amount").cast(AGG_MONEY).alias("gross_subtotal"),
            F.sum("discount_amount").cast(AGG_MONEY).alias("total_discounts"),
            F.sum("tax_amount").cast(AGG_MONEY).alias("total_tax"),
            F.sum("total_amount").cast(AGG_MONEY).alias("total_revenue"),
            F.avg("total_amount").cast(AVG_MONEY).alias("avg_order_value"),
        )
        .withColumn("_gold_updated_at", F.current_timestamp())
    )


def build_revenue_summary(orders: DataFrame, payments: DataFrame) -> DataFrame:
    active_orders = _active_only(orders)
    pay_agg = payments.groupBy("order_id").agg(
        F.sum(F.when(F.col("payment_status") == "captured", F.col("amount")).otherwise(0))
        .cast(AGG_MONEY)
        .alias("captured_amount"),
        F.sum(F.when(F.col("payment_status") == "refunded", F.col("amount")).otherwise(0))
        .cast(AGG_MONEY)
        .alias("refunded_amount"),
    )
    joined = active_orders.join(pay_agg, on="order_id", how="left")
    return (
        joined.groupBy("order_month", "shipping_country", "currency")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.sum(F.when(F.col("order_status") != "cancelled", 1).otherwise(0)).alias(
                "active_orders"
            ),
            F.sum(F.when(F.col("order_status") == "cancelled", 1).otherwise(0)).alias(
                "cancelled_orders"
            ),
            F.sum("total_amount").cast(AGG_MONEY).alias("gross_revenue"),
            F.sum(
                F.when(F.col("order_status") != "cancelled", F.col("total_amount")).otherwise(0)
            )
            .cast(AGG_MONEY)
            .alias("net_revenue"),
            F.coalesce(F.sum("captured_amount"), F.lit(0)).cast(AGG_MONEY).alias(
                "captured_payments_amount"
            ),
            F.coalesce(F.sum("refunded_amount"), F.lit(0)).cast(AGG_MONEY).alias(
                "refunded_payments_amount"
            ),
        )
        .withColumn(
            "cancellation_rate_pct",
            F.when(
                F.col("total_orders") > 0,
                F.round((F.col("cancelled_orders") * F.lit(100.0)) / F.col("total_orders"), 2),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn("_gold_updated_at", F.current_timestamp())
    )


def build_customer_lifetime_value(
    customers: DataFrame,
    orders: DataFrame,
    events: DataFrame,
    use_broadcast: bool = True,
) -> DataFrame:
    active_customers = _active_only(customers)
    active_orders = _active_only(orders)

    order_agg = active_orders.groupBy("customer_id").agg(
        F.count("order_id").alias("total_orders"),
        F.sum(F.when(F.col("order_status") != "cancelled", 1).otherwise(0)).alias(
            "completed_orders"
        ),
        F.sum(F.when(F.col("order_status") == "cancelled", 1).otherwise(0)).alias(
            "cancelled_orders"
        ),
        F.sum("total_amount").cast(AGG_MONEY).alias("lifetime_gross_spend"),
        F.sum(F.when(F.col("order_status") != "cancelled", F.col("total_amount")).otherwise(0))
        .cast(AGG_MONEY)
        .alias("lifetime_net_spend"),
        F.avg(F.when(F.col("order_status") != "cancelled", F.col("total_amount")))
        .cast(AVG_MONEY)
        .alias("avg_order_value"),
        F.min("order_timestamp").alias("first_order_at"),
        F.max("order_timestamp").alias("last_order_at"),
    )

    event_agg = (
        events.filter(F.col("customer_id").isNotNull())
        .groupBy("customer_id")
        .agg(F.count("event_id").alias("total_events"))
    )

    cust_dim = active_customers.select(
        "customer_id",
        "email",
        "country",
        "city",
        "segment",
        "signup_date",
        "is_active",
    )
    left_cust = F.broadcast(cust_dim) if use_broadcast else cust_dim

    return (
        left_cust.join(order_agg, on="customer_id", how="left")
        .join(event_agg, on="customer_id", how="left")
        .withColumn("total_orders", F.coalesce(F.col("total_orders"), F.lit(0)))
        .withColumn("completed_orders", F.coalesce(F.col("completed_orders"), F.lit(0)))
        .withColumn("cancelled_orders", F.coalesce(F.col("cancelled_orders"), F.lit(0)))
        .withColumn("total_events", F.coalesce(F.col("total_events"), F.lit(0)))
        .withColumn(
            "lifetime_gross_spend",
            F.coalesce(F.col("lifetime_gross_spend"), F.lit(0).cast(AGG_MONEY)),
        )
        .withColumn(
            "lifetime_net_spend",
            F.coalesce(F.col("lifetime_net_spend"), F.lit(0).cast(AGG_MONEY)),
        )
        .withColumn(
            "avg_order_value",
            F.coalesce(F.col("avg_order_value"), F.lit(0).cast(AVG_MONEY)),
        )
        .withColumn(
            "customer_tier",
            F.when(F.col("lifetime_net_spend") >= F.lit(1500), F.lit("platinum"))
            .when(F.col("lifetime_net_spend") >= F.lit(750), F.lit("gold"))
            .when(F.col("lifetime_net_spend") >= F.lit(250), F.lit("silver"))
            .otherwise(F.lit("bronze")),
        )
        .withColumn("_gold_updated_at", F.current_timestamp())
    )


def build_product_sales(
    products: DataFrame,
    order_items: DataFrame,
    orders: DataFrame,
    use_broadcast: bool = True,
) -> DataFrame:
    valid_orders = _active_only(orders).filter(F.col("order_status") != "cancelled").select("order_id")
    active_items = order_items.join(valid_orders, on="order_id", how="inner")

    prod_dim = products.select(
        "product_id",
        "sku",
        "product_name",
        "category",
        "subcategory",
        "brand",
        "unit_price",
        "cost_price",
    )
    prod_side = F.broadcast(prod_dim) if use_broadcast else prod_dim

    return (
        prod_side.join(active_items, on="product_id", how="left")
        .groupBy(
            "product_id",
            "sku",
            "product_name",
            "category",
            "subcategory",
            "brand",
            "cost_price",
        )
        .agg(
            F.count("order_item_id").alias("order_line_count"),
            F.coalesce(F.sum("quantity"), F.lit(0)).alias("total_units_sold"),
            F.coalesce(
                F.sum(F.col("line_total") + F.col("discount_amount")),
                F.lit(0),
            )
            .cast(AGG_MONEY)
            .alias("gross_item_revenue"),
            F.coalesce(F.sum("discount_amount"), F.lit(0))
            .cast(AGG_MONEY)
            .alias("total_item_discount"),
            F.coalesce(F.sum("line_total"), F.lit(0)).cast(AGG_MONEY).alias("net_item_revenue"),
        )
        .withColumn(
            "estimated_cost",
            (F.col("total_units_sold") * F.col("cost_price")).cast(AGG_MONEY),
        )
        .withColumn(
            "estimated_gross_profit",
            (F.col("net_item_revenue") - F.col("estimated_cost")).cast(AGG_MONEY),
        )
        .withColumn(
            "avg_selling_price",
            F.when(
                F.col("total_units_sold") > 0,
                (F.col("net_item_revenue") / F.col("total_units_sold")).cast(AVG_MONEY),
            ).otherwise(F.lit(0).cast(AVG_MONEY)),
        )
        .drop("cost_price")
        .withColumn("_gold_updated_at", F.current_timestamp())
    )


def build_monthly_revenue(orders: DataFrame) -> DataFrame:
    active_orders = _active_only(orders)
    monthly = active_orders.groupBy("order_month").agg(
        F.count("order_id").alias("total_orders"),
        F.countDistinct("customer_id").alias("active_customers"),
        F.sum("total_amount").cast(AGG_MONEY).alias("gross_revenue"),
        F.sum(F.when(F.col("order_status") != "cancelled", F.col("total_amount")).otherwise(0))
        .cast(AGG_MONEY)
        .alias("net_revenue"),
    )
    w = Window.orderBy("order_month")
    return (
        monthly.withColumn("prev_month_net_revenue", F.lag("net_revenue").over(w))
        .withColumn(
            "mom_growth_pct",
            F.when(
                F.col("prev_month_net_revenue") > 0,
                F.round(
                    ((F.col("net_revenue") - F.col("prev_month_net_revenue")) / F.col("prev_month_net_revenue"))
                    * F.lit(100.0),
                    2,
                ),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn("_gold_updated_at", F.current_timestamp())
    )


def build_retention_cohorts(customers: DataFrame, orders: DataFrame) -> DataFrame:
    custs = _active_only(customers).select(
        "customer_id",
        F.date_format("signup_date", "yyyy-MM").alias("cohort_month"),
    )
    ords = (
        _active_only(orders)
        .filter(F.col("order_status") != "cancelled")
        .select("customer_id", "order_month", "total_amount")
    )
    return (
        ords.join(custs, on="customer_id", how="inner")
        .groupBy("cohort_month", "order_month")
        .agg(
            F.countDistinct("customer_id").alias("active_customers"),
            F.count("*").alias("order_count"),
            F.sum("total_amount").cast(AGG_MONEY).alias("cohort_revenue"),
        )
        .withColumn("_gold_updated_at", F.current_timestamp())
    )


def build_profitability_summary(product_sales: DataFrame) -> DataFrame:
    return (
        product_sales.groupBy("category", "brand")
        .agg(
            F.sum("total_units_sold").alias("units_sold"),
            F.sum("net_item_revenue").cast(AGG_MONEY).alias("net_revenue"),
            F.sum("estimated_cost").cast(AGG_MONEY).alias("total_cost"),
            F.sum("estimated_gross_profit").cast(AGG_MONEY).alias("gross_profit"),
        )
        .withColumn(
            "gross_margin_pct",
            F.when(
                F.col("net_revenue") > 0,
                F.round((F.col("gross_profit") / F.col("net_revenue")) * F.lit(100.0), 2),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn("_gold_updated_at", F.current_timestamp())
    )


def build_regional_sales(orders: DataFrame) -> DataFrame:
    return (
        _active_only(orders)
        .groupBy("shipping_country", "order_channel")
        .agg(
            F.count("order_id").alias("order_count"),
            F.countDistinct("customer_id").alias("unique_customers"),
            F.sum(F.when(F.col("order_status") != "cancelled", F.col("total_amount")).otherwise(0))
            .cast(AGG_MONEY)
            .alias("net_revenue"),
        )
        .withColumn("_gold_updated_at", F.current_timestamp())
    )


def build_refund_rates(orders: DataFrame, payments: DataFrame) -> DataFrame:
    pay_agg = payments.groupBy("order_id").agg(
        F.sum(F.when(F.col("payment_status") == "captured", F.col("amount")).otherwise(0))
        .cast(AGG_MONEY)
        .alias("captured_amount"),
        F.sum(F.when(F.col("payment_status") == "refunded", F.col("amount")).otherwise(0))
        .cast(AGG_MONEY)
        .alias("refunded_amount"),
    )
    return (
        _active_only(orders)
        .join(pay_agg, on="order_id", how="left")
        .groupBy("order_channel", "shipping_country")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.sum(F.when(F.col("order_status") == "cancelled", 1).otherwise(0)).alias("cancelled_orders"),
            F.coalesce(F.sum("captured_amount"), F.lit(0)).cast(AGG_MONEY).alias("captured_amount"),
            F.coalesce(F.sum("refunded_amount"), F.lit(0)).cast(AGG_MONEY).alias("refunded_amount"),
        )
        .withColumn(
            "refund_rate_pct",
            F.when(
                (F.col("captured_amount") + F.col("refunded_amount")) > 0,
                F.round(
                    (F.col("refunded_amount") / (F.col("captured_amount") + F.col("refunded_amount")))
                    * F.lit(100.0),
                    2,
                ),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn("_gold_updated_at", F.current_timestamp())
    )


def build_payment_reconciliation(orders: DataFrame, payments: DataFrame) -> DataFrame:
    pay_agg = payments.groupBy("order_id").agg(
        F.sum(F.when(F.col("payment_status") == "captured", F.col("amount")).otherwise(0))
        .cast(AGG_MONEY)
        .alias("captured_amount"),
        F.sum(F.when(F.col("payment_status") == "refunded", F.col("amount")).otherwise(0))
        .cast(AGG_MONEY)
        .alias("refunded_amount"),
    )
    return (
        _active_only(orders)
        .join(pay_agg, on="order_id", how="left")
        .select(
            "order_id",
            "order_date",
            "order_status",
            "total_amount",
            F.coalesce(F.col("captured_amount"), F.lit(0)).cast(AGG_MONEY).alias("captured_amount"),
            F.coalesce(F.col("refunded_amount"), F.lit(0)).cast(AGG_MONEY).alias("refunded_amount"),
        )
        .withColumn(
            "variance_amount",
            F.when(
                F.col("order_status") == "cancelled",
                (F.col("total_amount") - F.col("refunded_amount")).cast(AGG_MONEY),
            ).otherwise((F.col("total_amount") - F.col("captured_amount")).cast(AGG_MONEY)),
        )
        .withColumn(
            "reconciliation_status",
            F.when(F.abs(F.col("variance_amount")) <= F.lit(0.01), F.lit("reconciled")).otherwise(
                F.lit("exception")
            ),
        )
        .withColumn("_gold_updated_at", F.current_timestamp())
    )


def run_gold_pipeline(
    spark: SparkSession,
    silver_dir: Path,
    gold_dir: Path,
    use_broadcast_joins: bool = True,
) -> list[GoldTableResult]:
    """Build all Gold Delta business aggregate tables from Silver Delta tables."""
    logger = get_logger(__name__)

    customers = spark.read.format("delta").load(str(silver_dir / "customers"))
    products = spark.read.format("delta").load(str(silver_dir / "products"))
    orders = spark.read.format("delta").load(str(silver_dir / "orders"))
    order_items = spark.read.format("delta").load(str(silver_dir / "order_items"))
    payments = spark.read.format("delta").load(str(silver_dir / "payments"))
    events = spark.read.format("delta").load(str(silver_dir / "events"))

    product_sales_df = build_product_sales(
        products, order_items, orders, use_broadcast=use_broadcast_joins
    )

    specs: list[tuple[str, DataFrame, str | None]] = [
        ("daily_orders", build_daily_orders(orders), None),
        ("revenue_summary", build_revenue_summary(orders, payments), None),
        (
            "customer_lifetime_value",
            build_customer_lifetime_value(
                customers, orders, events, use_broadcast=use_broadcast_joins
            ),
            None,
        ),
        ("product_sales", product_sales_df, None),
        ("monthly_revenue", build_monthly_revenue(orders), None),
        ("retention_cohorts", build_retention_cohorts(customers, orders), None),
        ("profitability_summary", build_profitability_summary(product_sales_df), None),
        ("regional_sales", build_regional_sales(orders), None),
        ("refund_rates", build_refund_rates(orders, payments), None),
        ("payment_reconciliation", build_payment_reconciliation(orders, payments), None),
    ]

    results: list[GoldTableResult] = []
    for table_name, df, partition_col in specs:
        t0 = time.perf_counter()
        target_path = gold_dir / table_name
        count, version = _write_gold_delta(
            spark, df=df, target_path=target_path, partition_col=partition_col
        )
        elapsed_ms = int((time.perf_counter() - t0) * 1000)
        res = GoldTableResult(
            table_name=table_name,
            delta_path=str(target_path),
            row_count=count,
            delta_version=version,
            elapsed_ms=elapsed_ms,
        )
        logger.info("gold_delta_build_completed", **res.to_dict())
        results.append(res)

    return results
