"""End-to-end PySpark + Delta Lake medallion pipeline orchestrator."""

from __future__ import annotations

import json
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession

from config import get_logger
from spark_jobs.bronze import run_bronze_pipeline
from spark_jobs.gold import run_gold_pipeline
from spark_jobs.session import build_spark_session
from spark_jobs.silver import run_silver_pipeline


def run_medallion_pipeline(
    landing_dir: Path,
    bronze_dir: Path,
    silver_dir: Path,
    gold_dir: Path,
    stage: str = "all",
    entities: list[str] | None = None,
    use_broadcast_joins: bool = True,
    spark: SparkSession | None = None,
    run_id: str | None = None,
) -> dict[str, Any]:
    """Execute Bronze, Silver, and/or Gold Delta Lake stages and emit structured telemetry."""
    logger = get_logger(__name__)
    active_run_id = (
        run_id or f"med_{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
    )
    owns_spark = spark is None
    session = spark or build_spark_session(app_name=f"LakehouseMedallion-{stage}")

    t0 = time.perf_counter()
    summary: dict[str, Any] = {
        "run_id": active_run_id,
        "stage": stage,
        "started_at": datetime.now(UTC).isoformat(),
        "bronze": [],
        "silver": [],
        "gold": [],
    }
    try:
        if stage in ("bronze", "all"):
            summary["bronze"] = [
                r.to_dict()
                for r in run_bronze_pipeline(
                    session, landing_dir=landing_dir, bronze_dir=bronze_dir, entities=entities
                )
            ]
        if stage in ("silver", "all"):
            summary["silver"] = [
                r.to_dict()
                for r in run_silver_pipeline(
                    session, bronze_dir=bronze_dir, silver_dir=silver_dir, entities=entities
                )
            ]
        if stage in ("gold", "all"):
            summary["gold"] = [
                r.to_dict()
                for r in run_gold_pipeline(
                    session,
                    silver_dir=silver_dir,
                    gold_dir=gold_dir,
                    use_broadcast_joins=use_broadcast_joins,
                )
            ]
        summary["status"] = "succeeded"
    except Exception as exc:
        summary["status"] = "failed"
        summary["error"] = str(exc)
        logger.error("medallion_pipeline_failed", run_id=active_run_id, stage=stage, error=str(exc))
        raise
    finally:
        summary["finished_at"] = datetime.now(UTC).isoformat()
        summary["elapsed_ms"] = int((time.perf_counter() - t0) * 1000)

        runs_dir = gold_dir.parent / "checkpoints" / "medallion_runs"
        runs_dir.mkdir(parents=True, exist_ok=True)
        (runs_dir / f"{active_run_id}.json").write_text(
            json.dumps(summary, indent=2), encoding="utf-8"
        )
        if owns_spark:
            session.stop()

    logger.info(
        "medallion_pipeline_completed",
        run_id=active_run_id,
        stage=stage,
        elapsed_ms=summary["elapsed_ms"],
    )
    return summary
