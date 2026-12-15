"""Bronze Delta Lake ingestion job: raw landing JSONL -> Bronze Delta tables."""

from __future__ import annotations

import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from config import get_logger
from ingestion.contracts import CORE_ENTITIES, ENTITY_SPECS
from spark_jobs.schemas import LANDING_SCHEMAS


@dataclass(frozen=True)
class BronzeTableResult:
    """Telemetry for a single Bronze Delta table load."""

    entity_name: str
    source_path: str
    delta_path: str
    input_rows: int
    bronze_total_rows: int
    delta_version: int
    elapsed_ms: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _dedupe_latest(df: DataFrame, primary_key: str, watermark_col: str) -> DataFrame:
    window = Window.partitionBy(primary_key).orderBy(
        F.col(watermark_col).desc(),
        F.col("_ingested_at").desc(),
    )
    return (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def ingest_entity_to_bronze(
    spark: SparkSession,
    entity_name: str,
    landing_dir: Path,
    bronze_dir: Path,
) -> BronzeTableResult:
    """Load landing JSONL for an entity into a genuine Bronze Delta table using MERGE."""
    logger = get_logger(__name__)
    t0 = time.perf_counter()

    spec = ENTITY_SPECS[entity_name]
    schema = LANDING_SCHEMAS[entity_name]
    source_path = landing_dir / entity_name / "records.jsonl"
    if not source_path.exists():
        raise FileNotFoundError(f"Landing JSONL not found for '{entity_name}': {source_path}")

    delta_path = bronze_dir / entity_name
    delta_path.parent.mkdir(parents=True, exist_ok=True)

    raw_df = spark.read.schema(schema).json(str(source_path))
    deduped_df = _dedupe_latest(raw_df, spec.primary_key, spec.watermark_column)
    bronze_df = (
        deduped_df.withColumn("_bronze_loaded_at", F.current_timestamp())
        .withColumn("_ingest_date", F.to_date(F.to_timestamp(F.col("_ingested_at"))))
        .withColumn("_schema_version", F.lit("1.0"))
        .withColumn("_batch_id", F.col("_run_id"))
        .cache()
    )
    input_rows = bronze_df.count()

    target_str = str(delta_path)
    pk = spec.primary_key
    wm = spec.watermark_column

    try:
        if DeltaTable.isDeltaTable(spark, target_str):
            delta_tbl = DeltaTable.forPath(spark, target_str)
            (
                delta_tbl.alias("t")
                .merge(bronze_df.alias("s"), f"t.{pk} = s.{pk}")
                .whenMatchedUpdateAll(
                    condition=(
                        f"s.{wm} > t.{wm} "
                        f"OR (s.{wm} = t.{wm} AND s._ingested_at > t._ingested_at)"
                    )
                )
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            (
                bronze_df.write.format("delta")
                .mode("overwrite")
                .partitionBy("_ingest_date")
                .save(target_str)
            )
    finally:
        bronze_df.unpersist()

    final_tbl = DeltaTable.forPath(spark, target_str)
    total_rows = final_tbl.toDF().count()
    version = int(final_tbl.history(1).select("version").collect()[0]["version"])
    elapsed_ms = int((time.perf_counter() - t0) * 1000)

    result = BronzeTableResult(
        entity_name=entity_name,
        source_path=str(source_path),
        delta_path=target_str,
        input_rows=input_rows,
        bronze_total_rows=total_rows,
        delta_version=version,
        elapsed_ms=elapsed_ms,
    )
    logger.info("bronze_delta_load_completed", **result.to_dict())
    return result


def run_bronze_pipeline(
    spark: SparkSession,
    landing_dir: Path,
    bronze_dir: Path,
    entities: list[str] | None = None,
) -> list[BronzeTableResult]:
    """Run Bronze Delta ingestion across requested entities."""
    target_entities = entities or list(CORE_ENTITIES)
    return [
        ingest_entity_to_bronze(spark, entity, landing_dir=landing_dir, bronze_dir=bronze_dir)
        for entity in target_entities
    ]
