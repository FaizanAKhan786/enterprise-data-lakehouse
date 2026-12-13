# Databricks notebook source
# Thin wrapper notebook calling reusable Silver Delta conformance, PII masking, and MERGE.
from pathlib import Path

from spark_jobs.session import build_spark_session
from spark_jobs.silver import run_silver_pipeline

try:
    adls_root = dbutils.widgets.get("adls_root")  # type: ignore[name-defined]
    env = dbutils.widgets.get("env")  # type: ignore[name-defined]
except NameError:
    adls_root = "./data"
    env = "dev"

spark_session = globals().get("spark") or build_spark_session(f"Silver-{env}")
base = Path(adls_root)
results = run_silver_pipeline(spark_session, bronze_dir=base / "bronze", silver_dir=base / "silver")
print([r.to_dict() for r in results])
