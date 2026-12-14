"""Shared task callables for Apache Airflow DAG and local E2E DAG execution."""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
import time
import uuid
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from config import configure_logging, get_logger, get_settings
from ingestion.contracts import CORE_ENTITIES
from ingestion.pipeline import IncrementalIngestionPipeline
from scripts.load_warehouse import load_warehouse_tables
from spark_jobs.pipeline import run_medallion_pipeline
from spark_jobs.session import build_spark_session


@dataclass(frozen=True)
class TaskRunSummary:
    """Execution telemetry for one orchestrated pipeline task."""

    task_id: str
    status: str
    attempts: int
    elapsed_ms: int
    output: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def run_with_retries(
    fn: Any,
    task_id: str,
    retries: int = 2,
    delay_seconds: float = 0.5,
) -> TaskRunSummary:
    """Execute a callable task step with deterministic bounded retry handling."""
    t0 = time.perf_counter()
    attempts = 0
    while True:
        attempts += 1
        try:
            output = fn()
            break
        except Exception:
            if attempts > retries:
                raise
            if delay_seconds > 0:
                time.sleep(delay_seconds)
    return TaskRunSummary(
        task_id=task_id,
        status="success",
        attempts=attempts,
        elapsed_ms=int((time.perf_counter() - t0) * 1000),
        output=output,
    )


def build_deterministic_run_id(logical_date: str | None = None, dag_run_id: str | None = None) -> str:
    """Generate a backfill-safe deterministic run identifier when dag_run_id is provided."""
    if dag_run_id:
        sanitized = "".join(ch if ch.isalnum() or ch in "-_" else "_" for ch in dag_run_id)
        return f"af_{sanitized}"[:60]
    if logical_date:
        sanitized = "".join(ch if ch.isalnum() else "" for ch in logical_date)
        return f"af_{sanitized}_{uuid.uuid4().hex[:6]}"
    return f"e2e_{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:6]}"


def task_preflight_check(
    source_dir: Path,
    landing_dir: Path,
    bronze_dir: Path,
    silver_dir: Path,
    gold_dir: Path,
    checkpoint_dir: Path,
    source_mode: str = "files",
) -> dict[str, Any]:
    """Ensure required storage directories and source inputs exist before pipeline execution."""
    logger = get_logger(__name__)
    for path in (landing_dir, bronze_dir, silver_dir, gold_dir, checkpoint_dir):
        path.mkdir(parents=True, exist_ok=True)

    if source_mode == "files" and not source_dir.exists():
        raise FileNotFoundError(f"Source directory does not exist: {source_dir}")

    payload = {
        "source_mode": source_mode,
        "source_dir": str(source_dir),
        "checked_at": datetime.now(UTC).isoformat(),
    }
    logger.info("dag_task_preflight_passed", **payload)
    return payload


def task_incremental_ingestion(
    run_id: str,
    source_mode: str,
    source_dir: Path,
    landing_dir: Path,
    checkpoint_path: Path,
    postgres_dsn: str | None = None,
    lookback_minutes: int = 60,
    full_refresh: bool = False,
) -> dict[str, Any]:
    """Execute Day 2 incremental ingestion idempotently."""
    pipeline = IncrementalIngestionPipeline.from_settings(
        source_mode=source_mode,
        source_dir=source_dir,
        landing_dir=landing_dir,
        checkpoint_path=checkpoint_path,
        postgres_dsn=postgres_dsn,
        lookback_minutes=lookback_minutes,
    )
    results = pipeline.run(full_refresh=full_refresh, run_id=run_id)
    return {
        "run_id": run_id,
        "entities_processed": len(results),
        "total_read": sum(r.records_read for r in results),
        "total_new_or_updated": sum(r.records_new_or_updated for r in results),
        "total_landing_records": sum(r.total_landing_records for r in results),
    }


def task_medallion_stage(
    stage: str,
    run_id: str,
    landing_dir: Path,
    bronze_dir: Path,
    silver_dir: Path,
    gold_dir: Path,
    use_broadcast_joins: bool = True,
    spark: SparkSession | None = None,
) -> dict[str, Any]:
    """Execute one medallion stage (`bronze`, `silver`, or `gold`)."""
    return run_medallion_pipeline(
        landing_dir=landing_dir,
        bronze_dir=bronze_dir,
        silver_dir=silver_dir,
        gold_dir=gold_dir,
        stage=stage,
        use_broadcast_joins=use_broadcast_joins,
        spark=spark,
        run_id=f"{run_id}_{stage}",
    )


def task_warehouse_load(
    silver_dir: Path,
    gold_dir: Path,
    postgres_dsn: str | None = None,
    dw_schema: str = "analytics_dw",
    staging_export_dir: Path | None = None,
    spark: SparkSession | None = None,
) -> dict[str, Any]:
    """Load Silver & Gold Delta tables into PostgreSQL `analytics_dw` (or staging)."""
    loaded = load_warehouse_tables(
        silver_dir=silver_dir,
        gold_dir=gold_dir,
        postgres_dsn=postgres_dsn,
        dw_schema=dw_schema,
        staging_export_dir=staging_export_dir,
        spark=spark,
    )
    return {
        "tables_loaded": len(loaded),
        "total_rows_loaded": sum(item.rows_loaded for item in loaded),
        "tables": [item.to_dict() for item in loaded],
    }


def task_dbt_build(
    project_dir: Path = Path("dbt_project"),
    profiles_dir: Path = Path("dbt_project"),
    run_freshness: bool = True,
) -> dict[str, Any]:
    """Execute dbt source freshness and dbt build against PostgreSQL warehouse."""
    logger = get_logger(__name__)
    dbt_bin = shutil.which("dbt")
    if dbt_bin is None:
        candidate = Path(sys.executable).parent / ("dbt.exe" if sys.platform == "win32" else "dbt")
        dbt_bin = str(candidate) if candidate.exists() else "dbt"

    commands: list[list[str]] = []
    if run_freshness:
        commands.append(
            [
                dbt_bin,
                "source",
                "freshness",
                "--project-dir",
                str(project_dir),
                "--profiles-dir",
                str(profiles_dir),
            ]
        )
    commands.append(
        [
            dbt_bin,
            "build",
            "--project-dir",
            str(project_dir),
            "--profiles-dir",
            str(profiles_dir),
        ]
    )

    outputs: list[dict[str, Any]] = []
    for cmd in commands:
        proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
        outputs.append(
            {
                "command": " ".join(cmd),
                "returncode": proc.returncode,
                "stdout_tail": proc.stdout[-1000:],
            }
        )
        if proc.returncode != 0:
            raise RuntimeError(
                f"dbt command failed ({proc.returncode}): {proc.stdout}\n{proc.stderr}"
            )
    logger.info("dag_dbt_build_completed", commands_run=len(commands))
    return {"commands": outputs}


def task_data_quality_gate(
    bronze_dir: Path,
    silver_dir: Path,
    gold_dir: Path,
    spark: SparkSession | None = None,
) -> dict[str, Any]:
    """Verify genuine Delta logs, positive counts, and Silver-to-Gold revenue reconciliation."""
    logger = get_logger(__name__)
    owns_spark = spark is None
    session = spark or build_spark_session(app_name="LakehouseQualityGate", shuffle_partitions=2)
    try:
        for entity in CORE_ENTITIES:
            for layer_name, layer_dir in (("bronze", bronze_dir), ("silver", silver_dir)):
                path = layer_dir / entity
                if not DeltaTable.isDeltaTable(session, str(path)):
                    raise AssertionError(f"Missing {layer_name} Delta table: {path}")

        for gold_name in (
            "daily_orders",
            "revenue_summary",
            "customer_lifetime_value",
            "product_sales",
        ):
            path = gold_dir / gold_name
            if not DeltaTable.isDeltaTable(session, str(path)):
                raise AssertionError(f"Missing gold Delta table: {path}")

        silver_orders = session.read.format("delta").load(str(silver_dir / "orders"))
        gold_daily = session.read.format("delta").load(str(gold_dir / "daily_orders"))

        silver_count = silver_orders.count()
        silver_rev = Decimal(str(silver_orders.agg(F.sum("total_amount")).collect()[0][0] or "0"))
        gold_rev = Decimal(str(gold_daily.agg(F.sum("total_revenue")).collect()[0][0] or "0"))

        if silver_count <= 0:
            raise AssertionError("Silver orders table is empty.")
        if abs(silver_rev - gold_rev) > Decimal("0.01"):
            raise AssertionError(
                f"Revenue reconciliation mismatch: silver={silver_rev}, gold={gold_rev}"
            )

        report = {
            "silver_orders_count": silver_count,
            "silver_total_revenue": str(silver_rev),
            "gold_daily_revenue": str(gold_rev),
            "reconciled": True,
            "checked_at": datetime.now(UTC).isoformat(),
        }
        logger.info("dag_quality_gate_passed", **report)
        return report
    finally:
        if owns_spark:
            session.stop()


def run_local_dag_pipeline(
    source_mode: str = "files",
    source_dir: Path | None = None,
    landing_dir: Path | None = None,
    bronze_dir: Path | None = None,
    silver_dir: Path | None = None,
    gold_dir: Path | None = None,
    checkpoint_dir: Path | None = None,
    postgres_dsn: str | None = None,
    staging_export_dir: Path | None = None,
    logical_date: str | None = None,
    max_retries: int = 2,
    spark: SparkSession | None = None,
) -> dict[str, Any]:
    """Execute the full Airflow task graph sequentially in topological order."""
    settings = get_settings()
    src_dir = source_dir or settings.raw_data_dir
    land_dir = landing_dir or (settings.lakehouse_base_dir / "landing")
    brz_dir = bronze_dir or settings.bronze_dir
    slv_dir = silver_dir or settings.silver_dir
    gld_dir = gold_dir or settings.gold_dir
    ckpt_dir = checkpoint_dir or settings.checkpoint_dir
    ckpt_file = ckpt_dir / "ingestion_watermarks.json"
    run_id = build_deterministic_run_id(logical_date=logical_date)

    owns_spark = spark is None
    shared_spark = spark or build_spark_session(
        app_name="LakehouseLocalDAG",
        shuffle_partitions=2,
    )

    steps = [
        (
            "preflight_check",
            lambda: task_preflight_check(
                source_dir=src_dir,
                landing_dir=land_dir,
                bronze_dir=brz_dir,
                silver_dir=slv_dir,
                gold_dir=gld_dir,
                checkpoint_dir=ckpt_dir,
                source_mode=source_mode,
            ),
        ),
        (
            "incremental_ingestion",
            lambda: task_incremental_ingestion(
                run_id=run_id,
                source_mode=source_mode,
                source_dir=src_dir,
                landing_dir=land_dir,
                checkpoint_path=ckpt_file,
                postgres_dsn=postgres_dsn,
            ),
        ),
        (
            "bronze_delta_load",
            lambda: task_medallion_stage(
                stage="bronze",
                run_id=run_id,
                landing_dir=land_dir,
                bronze_dir=brz_dir,
                silver_dir=slv_dir,
                gold_dir=gld_dir,
                spark=shared_spark,
            ),
        ),
        (
            "silver_delta_transform",
            lambda: task_medallion_stage(
                stage="silver",
                run_id=run_id,
                landing_dir=land_dir,
                bronze_dir=brz_dir,
                silver_dir=slv_dir,
                gold_dir=gld_dir,
                spark=shared_spark,
            ),
        ),
        (
            "gold_delta_aggregate",
            lambda: task_medallion_stage(
                stage="gold",
                run_id=run_id,
                landing_dir=land_dir,
                bronze_dir=brz_dir,
                silver_dir=slv_dir,
                gold_dir=gld_dir,
                spark=shared_spark,
            ),
        ),
        (
            "warehouse_load",
            lambda: task_warehouse_load(
                silver_dir=slv_dir,
                gold_dir=gld_dir,
                postgres_dsn=postgres_dsn,
                dw_schema=settings.postgres_dw_schema,
                staging_export_dir=staging_export_dir,
                spark=shared_spark,
            ),
        ),
        (
            "data_quality_gate",
            lambda: task_data_quality_gate(
                bronze_dir=brz_dir,
                silver_dir=slv_dir,
                gold_dir=gld_dir,
                spark=shared_spark,
            ),
        ),
    ]

    task_results: list[TaskRunSummary] = []
    t_all = time.perf_counter()
    try:
        for task_id, fn in steps:
            task_results.append(
                run_with_retries(fn, task_id=task_id, retries=max_retries, delay_seconds=0.5)
            )
    finally:
        if owns_spark:
            shared_spark.stop()

    summary = {
        "run_id": run_id,
        "logical_date": logical_date or datetime.now(UTC).date().isoformat(),
        "status": "success",
        "elapsed_ms": int((time.perf_counter() - t_all) * 1000),
        "tasks": [t.to_dict() for t in task_results],
    }
    runs_dir = ckpt_dir / "airflow_runs"
    runs_dir.mkdir(parents=True, exist_ok=True)
    (runs_dir / f"{run_id}.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Execute the end-to-end lakehouse DAG locally.")
    parser.add_argument("--source-mode", choices=("files", "postgres", "hybrid"), default="files")
    parser.add_argument("--skip-postgres", action="store_true")
    parser.add_argument("--logical-date", default=None)
    parser.add_argument("--staging-dir", type=Path, default=Path("data/warehouse_staging"))
    args = parser.parse_args()

    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)

    summary = run_local_dag_pipeline(
        source_mode=args.source_mode,
        postgres_dsn=None if args.skip_postgres else settings.postgres_dsn,
        staging_export_dir=args.staging_dir if args.skip_postgres else None,
        logical_date=args.logical_date,
    )
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
