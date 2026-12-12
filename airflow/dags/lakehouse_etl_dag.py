"""Apache Airflow DAG orchestrating the end-to-end Enterprise Data Lakehouse ETL."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from airflow.models.param import Param
from airflow.operators.python import PythonOperator

from airflow import DAG
from config import configure_logging, get_logger, get_settings
from scripts.orchestrate_e2e import (
    build_deterministic_run_id,
    task_data_quality_gate,
    task_dbt_build,
    task_incremental_ingestion,
    task_medallion_stage,
    task_preflight_check,
    task_warehouse_load,
)


def _on_task_failure(context: dict[str, Any]) -> None:
    """Emit structured failure telemetry when an Airflow task fails."""
    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)
    logger = get_logger("airflow.dag.failure")
    ti = context.get("task_instance")
    logger.error(
        "airflow_task_failed",
        dag_id=getattr(ti, "dag_id", None),
        task_id=getattr(ti, "task_id", None),
        run_id=context.get("run_id"),
        logical_date=str(context.get("logical_date")),
        exception=str(context.get("exception")),
    )


def _get_run_id(context: dict[str, Any]) -> str:
    logical_date = context.get("logical_date")
    dag_run = context.get("dag_run")
    dag_run_id = getattr(dag_run, "run_id", None) or context.get("run_id")
    return build_deterministic_run_id(
        logical_date=logical_date.isoformat() if logical_date else None,
        dag_run_id=str(dag_run_id) if dag_run_id else None,
    )


def _run_preflight(**context: Any) -> dict[str, Any]:
    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)
    params = context.get("params", {})
    return task_preflight_check(
        source_dir=settings.raw_data_dir,
        landing_dir=settings.lakehouse_base_dir / "landing",
        bronze_dir=settings.bronze_dir,
        silver_dir=settings.silver_dir,
        gold_dir=settings.gold_dir,
        checkpoint_dir=settings.checkpoint_dir,
        source_mode=str(params.get("source_mode", "files")),
    )


def _run_ingestion(**context: Any) -> dict[str, Any]:
    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)
    params = context.get("params", {})
    return task_incremental_ingestion(
        run_id=_get_run_id(context),
        source_mode=str(params.get("source_mode", "files")),
        source_dir=settings.raw_data_dir,
        landing_dir=settings.lakehouse_base_dir / "landing",
        checkpoint_path=settings.checkpoint_dir / "ingestion_watermarks.json",
        postgres_dsn=settings.postgres_dsn,
        lookback_minutes=int(params.get("lookback_minutes", 60)),
        full_refresh=bool(params.get("full_refresh", False)),
    )


def _run_bronze(**context: Any) -> dict[str, Any]:
    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)
    return task_medallion_stage(
        stage="bronze",
        run_id=_get_run_id(context),
        landing_dir=settings.lakehouse_base_dir / "landing",
        bronze_dir=settings.bronze_dir,
        silver_dir=settings.silver_dir,
        gold_dir=settings.gold_dir,
    )


def _run_silver(**context: Any) -> dict[str, Any]:
    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)
    return task_medallion_stage(
        stage="silver",
        run_id=_get_run_id(context),
        landing_dir=settings.lakehouse_base_dir / "landing",
        bronze_dir=settings.bronze_dir,
        silver_dir=settings.silver_dir,
        gold_dir=settings.gold_dir,
    )


def _run_gold(**context: Any) -> dict[str, Any]:
    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)
    params = context.get("params", {})
    return task_medallion_stage(
        stage="gold",
        run_id=_get_run_id(context),
        landing_dir=settings.lakehouse_base_dir / "landing",
        bronze_dir=settings.bronze_dir,
        silver_dir=settings.silver_dir,
        gold_dir=settings.gold_dir,
        use_broadcast_joins=bool(params.get("use_broadcast_joins", True)),
    )


def _run_warehouse_load(**context: Any) -> dict[str, Any]:
    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)
    return task_warehouse_load(
        silver_dir=settings.silver_dir,
        gold_dir=settings.gold_dir,
        postgres_dsn=settings.postgres_dsn,
        dw_schema=settings.postgres_dw_schema,
    )


def _run_dbt_build(**context: Any) -> dict[str, Any]:
    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)
    return task_dbt_build(
        project_dir=Path("/opt/lakehouse/dbt_project"),
        profiles_dir=Path("/opt/lakehouse/dbt_project"),
        run_freshness=True,
    )


def _run_quality_gate(**context: Any) -> dict[str, Any]:
    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)
    return task_data_quality_gate(
        bronze_dir=settings.bronze_dir,
        silver_dir=settings.silver_dir,
        gold_dir=settings.gold_dir,
    )


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": _on_task_failure,
}

with DAG(
    dag_id="enterprise_lakehouse_etl",
    description="End-to-end incremental ingestion, PySpark Delta medallion, and PostgreSQL warehouse load.",
    default_args=default_args,
    schedule="0 9 * * *",
    start_date=datetime(2026, 12, 9, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=90),
    tags=["enterprise", "lakehouse", "delta", "etl"],
    params={
        "source_mode": Param("files", enum=["files", "postgres", "hybrid"]),
        "lookback_minutes": Param(60, type="integer", minimum=0),
        "full_refresh": Param(False, type="boolean"),
        "use_broadcast_joins": Param(True, type="boolean"),
    },
) as dag:
    preflight_check = PythonOperator(
        task_id="preflight_check",
        python_callable=_run_preflight,
    )

    incremental_ingestion = PythonOperator(
        task_id="incremental_ingestion",
        python_callable=_run_ingestion,
    )

    bronze_delta_load = PythonOperator(
        task_id="bronze_delta_load",
        python_callable=_run_bronze,
    )

    silver_delta_transform = PythonOperator(
        task_id="silver_delta_transform",
        python_callable=_run_silver,
    )

    gold_delta_aggregate = PythonOperator(
        task_id="gold_delta_aggregate",
        python_callable=_run_gold,
    )

    warehouse_load = PythonOperator(
        task_id="warehouse_load",
        python_callable=_run_warehouse_load,
    )

    dbt_build = PythonOperator(
        task_id="dbt_build",
        python_callable=_run_dbt_build,
    )

    data_quality_gate = PythonOperator(
        task_id="data_quality_gate",
        python_callable=_run_quality_gate,
    )

    (
        preflight_check
        >> incremental_ingestion
        >> bronze_delta_load
        >> silver_delta_transform
        >> gold_delta_aggregate
        >> warehouse_load
        >> dbt_build
        >> data_quality_gate
    )
