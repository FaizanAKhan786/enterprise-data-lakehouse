"""Silver Delta Lake transformation job: cleansing, typing, PII masking, validation, MERGE."""

from __future__ import annotations

import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, DecimalType, IntegerType

from config import get_logger
from ingestion.contracts import CORE_ENTITIES, ENTITY_SPECS, VALID_CURRENCY_CODES

MONEY_TYPE = DecimalType(12, 2)


@dataclass(frozen=True)
class SilverTableResult:
    """Telemetry for a single Silver Delta table transformation."""

    entity_name: str
    bronze_path: str
    silver_path: str
    bronze_rows: int
    valid_rows: int
    rejected_rows: int
    silver_total_rows: int
    delta_version: int
    elapsed_ms: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _dedupe_silver(df: DataFrame, primary_key: str, watermark_col: str) -> DataFrame:
    window = Window.partitionBy(primary_key).orderBy(
        F.col(watermark_col).desc(),
        F.col("_silver_updated_at").desc(),
    )
    return (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def _safe_is_deleted(df: DataFrame) -> Any:
    if "is_deleted" in df.columns:
        return F.coalesce(F.col("is_deleted").cast(BooleanType()), F.lit(False))
    return F.lit(False)


def _transform_customers(df: DataFrame) -> tuple[DataFrame, DataFrame, str | None]:
    normalized_email = F.lower(F.trim(F.col("email")))
    typed = df.select(
        F.trim(F.col("customer_id")).alias("customer_id"),
        normalized_email.alias("email"),
        F.sha2(normalized_email, 256).alias("email_sha256"),
        F.regexp_replace(normalized_email, r"(^[^@]{1,2})[^@]*(@.*$)", r"$1***$2").alias(
            "email_masked"
        ),
        F.trim(F.col("first_name")).alias("first_name"),
        F.trim(F.col("last_name")).alias("last_name"),
        F.upper(F.trim(F.col("country"))).alias("country"),
        F.trim(F.col("city")).alias("city"),
        F.lower(F.trim(F.col("segment"))).alias("segment"),
        F.to_date(F.col("signup_date")).alias("signup_date"),
        F.coalesce(F.col("is_active"), F.lit(True)).alias("is_active"),
        _safe_is_deleted(df).alias("is_deleted"),
        F.to_timestamp(F.col("created_at")).alias("created_at"),
        F.to_timestamp(F.col("updated_at")).alias("updated_at"),
        F.current_timestamp().alias("_silver_updated_at"),
    )
    valid_cond = (
        F.col("customer_id").isNotNull()
        & (F.length("customer_id") > 0)
        & F.col("email").contains("@")
        & F.col("signup_date").isNotNull()
        & F.col("created_at").isNotNull()
        & F.col("updated_at").isNotNull()
    )
    invalid = typed.filter(~valid_cond).withColumn(
        "_rejection_reason",
        F.when(F.col("customer_id").isNull() | (F.length("customer_id") == 0), F.lit("missing_customer_id"))
        .when(~F.col("email").contains("@"), F.lit("invalid_email"))
        .otherwise(F.lit("invalid_dates_or_timestamps")),
    )
    return typed.filter(valid_cond), invalid, None


def _transform_products(df: DataFrame) -> tuple[DataFrame, DataFrame, str | None]:
    typed = df.select(
        F.trim(F.col("product_id")).alias("product_id"),
        F.upper(F.trim(F.col("sku"))).alias("sku"),
        F.trim(F.col("product_name")).alias("product_name"),
        F.trim(F.col("category")).alias("category"),
        F.trim(F.col("subcategory")).alias("subcategory"),
        F.trim(F.col("brand")).alias("brand"),
        F.col("unit_price").cast(MONEY_TYPE).alias("unit_price"),
        F.col("cost_price").cast(MONEY_TYPE).alias("cost_price"),
        F.upper(F.coalesce(F.trim(F.col("currency")), F.lit("USD"))).alias("currency"),
        F.coalesce(F.col("is_active"), F.lit(True)).alias("is_active"),
        F.to_timestamp(F.col("created_at")).alias("created_at"),
        F.to_timestamp(F.col("updated_at")).alias("updated_at"),
        F.current_timestamp().alias("_silver_updated_at"),
    ).withColumn("unit_margin", (F.col("unit_price") - F.col("cost_price")).cast(MONEY_TYPE))

    valid_cond = (
        F.col("product_id").isNotNull()
        & F.col("sku").isNotNull()
        & F.col("currency").isin(list(VALID_CURRENCY_CODES))
        & (F.col("unit_price") >= F.lit(0))
        & (F.col("cost_price") >= F.lit(0))
        & F.col("updated_at").isNotNull()
    )
    invalid = typed.filter(~valid_cond).withColumn(
        "_rejection_reason",
        F.when(~F.col("currency").isin(list(VALID_CURRENCY_CODES)), F.lit("invalid_currency"))
        .when(F.col("unit_price") < 0, F.lit("negative_price"))
        .otherwise(F.lit("missing_required_product_fields")),
    )
    return typed.filter(valid_cond), invalid, None


def _transform_orders(df: DataFrame) -> tuple[DataFrame, DataFrame, str | None]:
    typed = (
        df.select(
            F.trim(F.col("order_id")).alias("order_id"),
            F.trim(F.col("customer_id")).alias("customer_id"),
            F.lower(F.trim(F.col("order_status"))).alias("order_status"),
            F.lower(F.trim(F.col("order_channel"))).alias("order_channel"),
            F.upper(F.coalesce(F.trim(F.col("currency")), F.lit("USD"))).alias("currency"),
            F.col("subtotal_amount").cast(MONEY_TYPE).alias("subtotal_amount"),
            F.coalesce(F.col("discount_amount").cast(MONEY_TYPE), F.lit(0).cast(MONEY_TYPE)).alias(
                "discount_amount"
            ),
            F.coalesce(F.col("tax_amount").cast(MONEY_TYPE), F.lit(0).cast(MONEY_TYPE)).alias(
                "tax_amount"
            ),
            F.col("total_amount").cast(MONEY_TYPE).alias("total_amount"),
            F.upper(F.trim(F.col("shipping_country"))).alias("shipping_country"),
            _safe_is_deleted(df).alias("is_deleted"),
            F.to_timestamp(F.col("order_timestamp")).alias("order_timestamp"),
            F.to_timestamp(F.col("updated_at")).alias("updated_at"),
            F.current_timestamp().alias("_silver_updated_at"),
        )
        .withColumn("order_date", F.to_date(F.col("order_timestamp")))
        .withColumn("order_month", F.date_format(F.col("order_timestamp"), "yyyy-MM"))
    )
    expected_total = F.col("subtotal_amount") - F.col("discount_amount") + F.col("tax_amount")
    valid_cond = (
        F.col("order_id").isNotNull()
        & F.col("customer_id").isNotNull()
        & (F.length("customer_id") > 0)
        & F.col("currency").isin(list(VALID_CURRENCY_CODES))
        & F.col("order_timestamp").isNotNull()
        & F.col("updated_at").isNotNull()
        & (F.col("total_amount") >= F.lit(0))
        & (F.abs(expected_total - F.col("total_amount")) <= F.lit(0.02))
    )
    invalid = typed.filter(~valid_cond).withColumn(
        "_rejection_reason",
        F.when(F.col("customer_id").isNull() | (F.length("customer_id") == 0), F.lit("missing_customer_id"))
        .when(~F.col("currency").isin(list(VALID_CURRENCY_CODES)), F.lit("invalid_currency"))
        .when(F.abs(expected_total - F.col("total_amount")) > F.lit(0.02), F.lit("order_total_mismatch"))
        .otherwise(F.lit("invalid_order_fields")),
    )
    return typed.filter(valid_cond), invalid, "order_month"


def _transform_order_items(df: DataFrame) -> tuple[DataFrame, DataFrame, str | None]:
    typed = df.select(
        F.trim(F.col("order_item_id")).alias("order_item_id"),
        F.trim(F.col("order_id")).alias("order_id"),
        F.trim(F.col("product_id")).alias("product_id"),
        F.col("quantity").cast(IntegerType()).alias("quantity"),
        F.col("unit_price").cast(MONEY_TYPE).alias("unit_price"),
        F.coalesce(F.col("discount_amount").cast(MONEY_TYPE), F.lit(0).cast(MONEY_TYPE)).alias(
            "discount_amount"
        ),
        F.col("line_total").cast(MONEY_TYPE).alias("line_total"),
        F.to_timestamp(F.col("created_at")).alias("created_at"),
        F.to_timestamp(F.col("updated_at")).alias("updated_at"),
        F.current_timestamp().alias("_silver_updated_at"),
    )
    valid_cond = (
        F.col("order_item_id").isNotNull()
        & F.col("order_id").isNotNull()
        & F.col("product_id").isNotNull()
        & (F.col("quantity") > F.lit(0))
        & (F.col("line_total") >= F.lit(0))
        & F.col("updated_at").isNotNull()
    )
    invalid = typed.filter(~valid_cond).withColumn(
        "_rejection_reason", F.lit("invalid_order_item_fields")
    )
    return typed.filter(valid_cond), invalid, None


def _transform_payments(df: DataFrame) -> tuple[DataFrame, DataFrame, str | None]:
    typed = df.select(
        F.trim(F.col("payment_id")).alias("payment_id"),
        F.trim(F.col("order_id")).alias("order_id"),
        F.lower(F.trim(F.col("payment_method"))).alias("payment_method"),
        F.lower(F.trim(F.col("payment_status"))).alias("payment_status"),
        F.col("amount").cast(MONEY_TYPE).alias("amount"),
        F.upper(F.coalesce(F.trim(F.col("currency")), F.lit("USD"))).alias("currency"),
        F.trim(F.col("transaction_ref")).alias("transaction_ref"),
        F.to_timestamp(F.col("paid_at")).alias("paid_at"),
        F.to_timestamp(F.col("updated_at")).alias("updated_at"),
        F.current_timestamp().alias("_silver_updated_at"),
    )
    valid_cond = (
        F.col("payment_id").isNotNull()
        & F.col("order_id").isNotNull()
        & F.col("currency").isin(list(VALID_CURRENCY_CODES))
        & (F.col("amount") >= F.lit(0))
        & F.col("updated_at").isNotNull()
    )
    invalid = typed.filter(~valid_cond).withColumn(
        "_rejection_reason",
        F.when(~F.col("currency").isin(list(VALID_CURRENCY_CODES)), F.lit("invalid_currency"))
        .otherwise(F.lit("invalid_payment_fields")),
    )
    return typed.filter(valid_cond), invalid, None


def _transform_events(df: DataFrame) -> tuple[DataFrame, DataFrame, str | None]:
    typed = (
        df.select(
            F.trim(F.col("event_id")).alias("event_id"),
            F.when(F.length(F.trim(F.col("customer_id"))) > 0, F.trim(F.col("customer_id"))).alias(
                "customer_id"
            ),
            F.trim(F.col("session_id")).alias("session_id"),
            F.lower(F.trim(F.col("event_type"))).alias("event_type"),
            F.when(F.length(F.trim(F.col("product_id"))) > 0, F.trim(F.col("product_id"))).alias(
                "product_id"
            ),
            F.trim(F.col("page_url")).alias("page_url"),
            F.lower(F.trim(F.col("device_type"))).alias("device_type"),
            F.to_timestamp(F.col("event_timestamp")).alias("event_timestamp"),
            F.current_timestamp().alias("_silver_updated_at"),
        )
        .withColumn("event_date", F.to_date(F.col("event_timestamp")))
        .withColumn("event_month", F.date_format(F.col("event_timestamp"), "yyyy-MM"))
    )
    valid_cond = (
        F.col("event_id").isNotNull()
        & F.col("session_id").isNotNull()
        & F.col("event_type").isNotNull()
        & F.col("event_timestamp").isNotNull()
    )
    invalid = typed.filter(~valid_cond).withColumn(
        "_rejection_reason", F.lit("invalid_event_fields")
    )
    return typed.filter(valid_cond), invalid, "event_month"


TRANSFORMERS = {
    "customers": _transform_customers,
    "products": _transform_products,
    "orders": _transform_orders,
    "order_items": _transform_order_items,
    "payments": _transform_payments,
    "events": _transform_events,
}

CDF_ENABLED_ENTITIES = frozenset({"customers", "orders", "payments"})


def transform_entity_to_silver(
    spark: SparkSession,
    entity_name: str,
    bronze_dir: Path,
    silver_dir: Path,
) -> SilverTableResult:
    """Transform Bronze Delta records into a validated, deduplicated Silver Delta table."""
    logger = get_logger(__name__)
    t0 = time.perf_counter()

    spec = ENTITY_SPECS[entity_name]
    bronze_path = bronze_dir / entity_name
    if not DeltaTable.isDeltaTable(spark, str(bronze_path)):
        raise FileNotFoundError(f"Bronze Delta table not found: {bronze_path}")

    silver_path = silver_dir / entity_name
    silver_path.parent.mkdir(parents=True, exist_ok=True)

    bronze_df = spark.read.format("delta").load(str(bronze_path))
    bronze_rows = bronze_df.count()

    valid_df, invalid_df, partition_col = TRANSFORMERS[entity_name](bronze_df)
    deduped_df = _dedupe_silver(valid_df, spec.primary_key, spec.watermark_column).cache()
    invalid_cached = invalid_df.cache()

    try:
        valid_rows = deduped_df.count()
        rejected_rows = invalid_cached.count()

        if rejected_rows > 0:
            quarantine_path = silver_dir / "_quarantine" / entity_name
            invalid_cached.write.format("delta").mode("append").option(
                "mergeSchema", "true"
            ).save(str(quarantine_path))
            logger.warning(
                "silver_rejected_rows_quarantined",
                entity=entity_name,
                rejected_rows=rejected_rows,
                quarantine_path=str(quarantine_path),
            )

        target_str = str(silver_path)
        pk = spec.primary_key
        wm = spec.watermark_column

        if DeltaTable.isDeltaTable(spark, target_str):
            delta_tbl = DeltaTable.forPath(spark, target_str)
            (
                delta_tbl.alias("t")
                .merge(deduped_df.alias("s"), f"t.{pk} = s.{pk}")
                .whenMatchedUpdateAll(condition=f"s.{wm} >= t.{wm}")
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            prev_cdf = spark.conf.get(
                "spark.databricks.delta.properties.defaults.enableChangeDataFeed", "false"
            )
            if entity_name in CDF_ENABLED_ENTITIES:
                spark.conf.set(
                    "spark.databricks.delta.properties.defaults.enableChangeDataFeed", "true"
                )
            try:
                writer = deduped_df.write.format("delta").mode("overwrite")
                if partition_col:
                    writer = writer.partitionBy(partition_col)
                writer.save(target_str)
            finally:
                spark.conf.set(
                    "spark.databricks.delta.properties.defaults.enableChangeDataFeed", prev_cdf
                )
    finally:
        deduped_df.unpersist()
        invalid_cached.unpersist()

    final_tbl = DeltaTable.forPath(spark, target_str)
    silver_total_rows = final_tbl.toDF().count()
    version = int(final_tbl.history(1).select("version").collect()[0]["version"])
    elapsed_ms = int((time.perf_counter() - t0) * 1000)

    result = SilverTableResult(
        entity_name=entity_name,
        bronze_path=str(bronze_path),
        silver_path=target_str,
        bronze_rows=bronze_rows,
        valid_rows=valid_rows,
        rejected_rows=rejected_rows,
        silver_total_rows=silver_total_rows,
        delta_version=version,
        elapsed_ms=elapsed_ms,
    )
    logger.info("silver_delta_transform_completed", **result.to_dict())
    return result


def run_silver_pipeline(
    spark: SparkSession,
    bronze_dir: Path,
    silver_dir: Path,
    entities: list[str] | None = None,
) -> list[SilverTableResult]:
    """Run Silver Delta transformations across requested entities."""
    target_entities = entities or list(CORE_ENTITIES)
    return [
        transform_entity_to_silver(spark, entity, bronze_dir=bronze_dir, silver_dir=silver_dir)
        for entity in target_entities
    ]
