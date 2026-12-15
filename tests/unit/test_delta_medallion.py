"""Unit and local Spark tests for Day 3 Delta Lake Bronze/Silver/Gold medallion pipelines."""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

import pytest
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, DecimalType, TimestampType

from ingestion.contracts import CORE_ENTITIES
from ingestion.pipeline import IncrementalIngestionPipeline
from scripts.generate_dataset import generate_dataset
from scripts.simulate_incremental_batch import simulate_incremental_batch
from spark_jobs.pipeline import run_medallion_pipeline
from spark_jobs.session import build_spark_session


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    session = build_spark_session(app_name="Day3DeltaTests", master="local[2]", shuffle_partitions=2)
    yield session
    session.stop()


def _assert_genuine_delta_table(spark: SparkSession, path: Path) -> None:
    assert (path / "_delta_log").is_dir(), f"Missing _delta_log directory at {path}"
    assert DeltaTable.isDeltaTable(spark, str(path)), f"Not a valid Delta table: {path}"
    log_commits = list((path / "_delta_log").glob("*.json"))
    assert len(log_commits) >= 1, f"No Delta transaction log JSON commits found at {path}"


@pytest.mark.unit
def test_medallion_delta_tables_schemas_reconciliation_and_idempotency(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    src_dir = tmp_path / "raw"
    land_dir = tmp_path / "landing"
    ckpt_path = tmp_path / "checkpoints" / "wm.json"
    bronze_dir = tmp_path / "bronze"
    silver_dir = tmp_path / "silver"
    gold_dir = tmp_path / "gold"

    manifest = generate_dataset(output_dir=src_dir, total_scale=300, seed=42)
    ing_pipeline = IncrementalIngestionPipeline.from_settings(
        source_mode="files",
        source_dir=src_dir,
        landing_dir=land_dir,
        checkpoint_path=ckpt_path,
        lookback_minutes=60,
    )
    ing_pipeline.run(run_id="day3-ing-1")

    # Run 1: full medallion pipeline
    run1 = run_medallion_pipeline(
        landing_dir=land_dir,
        bronze_dir=bronze_dir,
        silver_dir=silver_dir,
        gold_dir=gold_dir,
        stage="all",
        spark=spark,
        run_id="day3-med-1",
    )
    assert run1["status"] == "succeeded"

    for entity in CORE_ENTITIES:
        _assert_genuine_delta_table(spark, bronze_dir / entity)
        _assert_genuine_delta_table(spark, silver_dir / entity)
        bronze_cnt = spark.read.format("delta").load(str(bronze_dir / entity)).count()
        silver_cnt = spark.read.format("delta").load(str(silver_dir / entity)).count()
        assert bronze_cnt == manifest["counts"][entity]
        assert silver_cnt == manifest["counts"][entity]

    for gold_tbl in (
        "daily_orders",
        "revenue_summary",
        "customer_lifetime_value",
        "product_sales",
        "monthly_revenue",
        "retention_cohorts",
        "profitability_summary",
        "regional_sales",
        "refund_rates",
        "payment_reconciliation",
    ):
        _assert_genuine_delta_table(spark, gold_dir / gold_tbl)

    # Verify PII masking on Silver customers
    silver_custs = spark.read.format("delta").load(str(silver_dir / "customers"))
    assert {"email_sha256", "email_masked", "is_deleted"}.issubset(set(silver_custs.columns))
    sample_cust = silver_custs.select("email", "email_masked", "email_sha256").first()
    assert "***@" in sample_cust["email_masked"]
    assert len(sample_cust["email_sha256"]) == 64

    # Verify explicit Silver data types (DecimalType, TimestampType, DateType)
    silver_orders = spark.read.format("delta").load(str(silver_dir / "orders"))
    orders_schema = {f.name: f.dataType for f in silver_orders.schema.fields}
    assert orders_schema["total_amount"] == DecimalType(12, 2)
    assert orders_schema["order_timestamp"] == TimestampType()
    assert orders_schema["order_date"] == DateType()

    # Verify anonymous clickstream events (nullable customer_id) are retained cleanly
    silver_events = spark.read.format("delta").load(str(silver_dir / "events"))
    assert silver_events.count() == manifest["counts"]["events"]

    # Verify Gold aggregates reconcile with Silver orders
    gold_daily = spark.read.format("delta").load(str(gold_dir / "daily_orders"))
    silver_rev = silver_orders.agg(F.sum("total_amount")).collect()[0][0]
    gold_rev = gold_daily.agg(F.sum("total_revenue")).collect()[0][0]
    assert Decimal(str(silver_rev)) == Decimal(str(gold_rev))

    gold_clv = spark.read.format("delta").load(str(gold_dir / "customer_lifetime_value"))
    assert gold_clv.count() == manifest["counts"]["customers"]
    clv_orders_sum = gold_clv.agg(F.sum("total_orders")).collect()[0][0]
    assert int(clv_orders_sum) == manifest["counts"]["orders"]

    # Run 2: idempotent rerun on orders & payments -> zero duplicate rows
    run2 = run_medallion_pipeline(
        landing_dir=land_dir,
        bronze_dir=bronze_dir,
        silver_dir=silver_dir,
        gold_dir=gold_dir,
        stage="all",
        entities=["orders", "payments"],
        spark=spark,
        run_id="day3-med-2",
    )
    assert run2["status"] == "succeeded"
    for entity in ("orders", "payments"):
        assert (
            spark.read.format("delta").load(str(silver_dir / entity)).count()
            == manifest["counts"][entity]
        )

    # Run 3: incremental updates + new records -> MERGE updates existing & inserts new
    sim = simulate_incremental_batch(source_dir=src_dir, updates_count=3, new_orders_count=4, seed=77)
    ing_pipeline.run(entities=["orders", "payments"], run_id="day3-ing-2")
    run3 = run_medallion_pipeline(
        landing_dir=land_dir,
        bronze_dir=bronze_dir,
        silver_dir=silver_dir,
        gold_dir=gold_dir,
        stage="all",
        entities=["orders", "payments"],
        spark=spark,
        run_id="day3-med-3",
    )
    assert run3["status"] == "succeeded"
    assert (
        spark.read.format("delta").load(str(silver_dir / "orders")).count()
        == manifest["counts"]["orders"] + sim["new_orders"]
    )
    assert (
        spark.read.format("delta").load(str(silver_dir / "payments")).count()
        == manifest["counts"]["payments"] + sim["new_payments"]
    )
    orders_history = DeltaTable.forPath(spark, str(silver_dir / "orders")).history().collect()
    assert len(orders_history) >= 3

    # Verify Delta Time Travel (versionAsOf=0) and Change Data Feed (table_changes)
    v0_count = (
        spark.read.format("delta")
        .option("versionAsOf", 0)
        .load(str(silver_dir / "orders"))
        .count()
    )
    assert v0_count == manifest["counts"]["orders"]
    cdf_rows = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", 0)
        .load(str(silver_dir / "orders"))
        .count()
    )
    assert cdf_rows >= manifest["counts"]["orders"]

    # Verify consistent Delta version-pinned Snowflake Parquet snapshot export
    from scripts.load_warehouse import export_snowflake_parquet_snapshot

    sf_dir = tmp_path / "snowflake_stage"
    sf_manifest = export_snowflake_parquet_snapshot(
        silver_dir=silver_dir, gold_dir=gold_dir, output_dir=sf_dir, spark=spark
    )
    assert len(sf_manifest["tables"]) == 9
    assert (sf_dir / "_snapshot_manifest.json").exists()


@pytest.mark.unit
def test_silver_quarantines_corrupt_order_total(spark: SparkSession, tmp_path: Path) -> None:
    land_dir = tmp_path / "landing"
    bronze_dir = tmp_path / "bronze"
    silver_dir = tmp_path / "silver"

    orders_land = land_dir / "orders"
    orders_land.mkdir(parents=True, exist_ok=True)
    records = [
        {
            "order_id": "ord-good-1",
            "customer_id": "cust-1",
            "order_status": "COMPLETED",
            "order_channel": "WEB",
            "currency": "usd",
            "subtotal_amount": "100.00",
            "discount_amount": "10.00",
            "tax_amount": "4.50",
            "total_amount": "94.50",
            "shipping_country": "qa",
            "order_timestamp": "2026-05-01T10:00:00+00:00",
            "updated_at": "2026-05-01T10:05:00+00:00",
            "_ingested_at": "2026-05-01T10:06:00+00:00",
            "_run_id": "r1",
            "_source_type": "csv",
        },
        {
            "order_id": "ord-bad-1",
            "customer_id": "cust-1",
            "order_status": "completed",
            "order_channel": "web",
            "currency": "USD",
            "subtotal_amount": "100.00",
            "discount_amount": "0.00",
            "tax_amount": "5.00",
            "total_amount": "12.00",  # corrupt mismatch
            "shipping_country": "QA",
            "order_timestamp": "2026-05-01T10:00:00+00:00",
            "updated_at": "2026-05-01T10:05:00+00:00",
            "_ingested_at": "2026-05-01T10:06:00+00:00",
            "_run_id": "r1",
            "_source_type": "csv",
        },
    ]
    (orders_land / "records.jsonl").write_text(
        "\n".join(json.dumps(r) for r in records) + "\n", encoding="utf-8"
    )

    from spark_jobs.bronze import ingest_entity_to_bronze
    from spark_jobs.silver import transform_entity_to_silver

    b_res = ingest_entity_to_bronze(spark, "orders", landing_dir=land_dir, bronze_dir=bronze_dir)
    assert b_res.bronze_total_rows == 2

    s_res = transform_entity_to_silver(spark, "orders", bronze_dir=bronze_dir, silver_dir=silver_dir)
    assert s_res.valid_rows == 1
    assert s_res.rejected_rows == 1
    q_path = silver_dir / "_quarantine" / "orders"
    assert DeltaTable.isDeltaTable(spark, str(q_path))
    q_row = spark.read.format("delta").load(str(q_path)).collect()[0]
    assert q_row["_rejection_reason"] == "order_total_mismatch"

    silver_row = spark.read.format("delta").load(str(silver_dir / "orders")).collect()[0]
    assert silver_row["order_id"] == "ord-good-1"
    assert silver_row["order_status"] == "completed"
    assert silver_row["shipping_country"] == "QA"
