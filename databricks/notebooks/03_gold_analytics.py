# Databricks notebook source
# Thin wrapper notebook building Gold Delta tables and exporting consistent Snowflake Parquet snapshot.
from pathlib import Path

from scripts.load_warehouse import export_snowflake_parquet_snapshot
from spark_jobs.gold import run_gold_pipeline
from spark_jobs.session import build_spark_session

try:
    adls_root = dbutils.widgets.get("adls_root")  # type: ignore[name-defined]
    env = dbutils.widgets.get("env")  # type: ignore[name-defined]
except NameError:
    adls_root = "./data"
    env = "dev"

spark_session = globals().get("spark") or build_spark_session(f"Gold-{env}")
base = Path(adls_root)
gold_results = run_gold_pipeline(spark_session, silver_dir=base / "silver", gold_dir=base / "gold")
manifest = export_snowflake_parquet_snapshot(
    silver_dir=base / "silver",
    gold_dir=base / "gold",
    output_dir=base / "snowflake_stage",
    spark=spark_session,
)
print({"gold": [r.to_dict() for r in gold_results], "snowflake_export": manifest})
