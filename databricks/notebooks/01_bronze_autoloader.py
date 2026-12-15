# Databricks notebook source
# Thin wrapper notebook calling reusable Bronze Delta ingestion modules.
from pathlib import Path

from spark_jobs.bronze import run_bronze_pipeline
from spark_jobs.session import build_spark_session

try:
    adls_root = dbutils.widgets.get("adls_root")  # type: ignore[name-defined]
    env = dbutils.widgets.get("env")  # type: ignore[name-defined]
except NameError:
    adls_root = "./data"
    env = "dev"

spark_session = globals().get("spark") or build_spark_session(f"Bronze-{env}")
base = Path(adls_root)
results = run_bronze_pipeline(spark_session, landing_dir=base / "landing", bronze_dir=base / "bronze")
print([r.to_dict() for r in results])
