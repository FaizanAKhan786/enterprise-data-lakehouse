"""End-to-end incremental ingestion orchestrator."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psycopg
from pydantic import ValidationError

from config import get_logger
from ingestion.adapters import (
    CsvSourceAdapter,
    JsonlSourceAdapter,
    ParquetSourceAdapter,
    PostgresSourceAdapter,
    RestApiSourceAdapter,
    SourceAdapter,
)
from ingestion.contracts import (
    ALL_RETAIL_ENTITIES,
    CORE_ENTITIES,
    ENTITY_SPECS,
    EntityIngestionResult,
)
from ingestion.exceptions import SchemaValidationError
from ingestion.landing import IdempotentLandingWriter
from ingestion.watermarks import (
    CompositeWatermarkStore,
    JsonWatermarkStore,
    PostgresWatermarkStore,
    WatermarkState,
    WatermarkStore,
    compute_effective_since,
)


class IncrementalIngestionPipeline:
    """Extracts, validates, and idempotently lands incremental batches."""

    def __init__(
        self,
        adapters: dict[str, SourceAdapter],
        watermark_store: WatermarkStore,
        landing_writer: IdempotentLandingWriter,
        pipeline_name: str = "retail_incremental_ingestion",
        lookback_minutes: int = 60,
        quarantine_invalid: bool = False,
        audit_postgres_dsn: str | None = None,
    ) -> None:
        self.adapters = adapters
        self.watermark_store = watermark_store
        self.landing_writer = landing_writer
        self.pipeline_name = pipeline_name
        self.lookback_minutes = lookback_minutes
        self.quarantine_invalid = quarantine_invalid
        self.audit_postgres_dsn = audit_postgres_dsn
        self._logger = get_logger(__name__)

    @classmethod
    def from_settings(
        cls,
        source_mode: str = "files",
        source_dir: Path | None = None,
        landing_dir: Path | None = None,
        checkpoint_path: Path | None = None,
        postgres_dsn: str | None = None,
        lookback_minutes: int = 60,
        quarantine_invalid: bool = False,
        include_fx_api: bool = False,
        include_extended: bool = False,
        rest_adapter: RestApiSourceAdapter | None = None,
    ) -> IncrementalIngestionPipeline:
        src_dir = source_dir or Path("data/raw")
        land_dir = landing_dir or Path("data/landing")
        ckpt_path = checkpoint_path or Path("data/checkpoints/ingestion_watermarks.json")

        csv_adapter = CsvSourceAdapter(src_dir)
        jsonl_adapter = JsonlSourceAdapter(src_dir)
        parquet_adapter = ParquetSourceAdapter(src_dir)
        target_entities = ALL_RETAIL_ENTITIES if include_extended else CORE_ENTITIES

        adapters: dict[str, SourceAdapter] = {}
        if source_mode == "files":
            for entity in target_entities:
                spec = ENTITY_SPECS[entity]
                adapters[entity] = csv_adapter if spec.default_format == "csv" else jsonl_adapter
        elif source_mode == "parquet":
            for entity in target_entities:
                adapters[entity] = parquet_adapter
        elif source_mode == "postgres":
            if not postgres_dsn:
                raise ValueError("postgres_dsn is required when source_mode='postgres'")
            pg_adapter = PostgresSourceAdapter(postgres_dsn)
            for entity in target_entities:
                adapters[entity] = pg_adapter
        elif source_mode == "hybrid":
            if not postgres_dsn:
                raise ValueError("postgres_dsn is required when source_mode='hybrid'")
            pg_adapter = PostgresSourceAdapter(postgres_dsn)
            for entity in target_entities:
                adapters[entity] = (
                    jsonl_adapter if entity in {"events", "refunds", "campaigns"} else pg_adapter
                )
        else:
            raise ValueError(f"Unsupported source_mode: {source_mode!r}")

        if include_fx_api or rest_adapter is not None:
            adapters["fx_rates"] = rest_adapter or RestApiSourceAdapter()

        pg_wm = PostgresWatermarkStore(postgres_dsn) if postgres_dsn else None
        wm_store = CompositeWatermarkStore(
            json_store=JsonWatermarkStore(ckpt_path),
            postgres_store=pg_wm,
            require_postgres=(source_mode == "postgres"),
        )
        return cls(
            adapters=adapters,
            watermark_store=wm_store,
            landing_writer=IdempotentLandingWriter(land_dir),
            lookback_minutes=lookback_minutes,
            quarantine_invalid=quarantine_invalid,
            audit_postgres_dsn=postgres_dsn,
        )

    def _write_local_run_manifest(
        self,
        run_id: str,
        status: str,
        started_at: datetime,
        finished_at: datetime | None,
        records_read: int,
        records_written: int,
        error_message: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        runs_dir = self.landing_writer.landing_dir / "_runs"
        runs_dir.mkdir(parents=True, exist_ok=True)
        payload = {
            "run_id": run_id,
            "pipeline_name": self.pipeline_name,
            "stage": "ingestion",
            "status": status,
            "started_at": started_at.isoformat(),
            "finished_at": finished_at.isoformat() if finished_at else None,
            "records_read": records_read,
            "records_written": records_written,
            "error_message": error_message,
            "metadata": metadata or {},
        }
        (runs_dir / f"{run_id}.json").write_text(json.dumps(payload, indent=2), encoding="utf-8")

    def _record_pipeline_run(
        self,
        run_id: str,
        status: str,
        started_at: datetime,
        finished_at: datetime | None,
        records_read: int,
        records_written: int,
        error_message: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        self._write_local_run_manifest(
            run_id=run_id,
            status=status,
            started_at=started_at,
            finished_at=finished_at,
            records_read=records_read,
            records_written=records_written,
            error_message=error_message,
            metadata=metadata,
        )
        if not self.audit_postgres_dsn:
            return
        try:
            with psycopg.connect(self.audit_postgres_dsn, connect_timeout=3) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO etl_audit.pipeline_runs (
                            run_id, pipeline_name, stage, status, started_at,
                            finished_at, records_read, records_written, error_message, metadata
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                        ON CONFLICT (run_id) DO UPDATE SET
                            status = EXCLUDED.status,
                            finished_at = EXCLUDED.finished_at,
                            records_read = EXCLUDED.records_read,
                            records_written = EXCLUDED.records_written,
                            error_message = EXCLUDED.error_message,
                            metadata = EXCLUDED.metadata;
                        """,
                        (
                            run_id,
                            self.pipeline_name,
                            "ingestion",
                            status,
                            started_at,
                            finished_at,
                            records_read,
                            records_written,
                            error_message,
                            json.dumps(metadata or {}),
                        ),
                    )
                conn.commit()
        except psycopg.Error as exc:
            self._logger.warning("pipeline_run_audit_skipped", error=str(exc))

    def ingest_entity(
        self,
        entity_name: str,
        run_id: str,
        full_refresh: bool = False,
    ) -> EntityIngestionResult:
        if entity_name not in self.adapters:
            raise ValueError(f"No adapter configured for entity '{entity_name}'")
        spec = ENTITY_SPECS[entity_name]
        adapter = self.adapters[entity_name]

        prev_state = (
            None
            if full_refresh
            else self.watermark_store.get_watermark(self.pipeline_name, entity_name)
        )
        prev_wm = prev_state.watermark_value if prev_state else None
        effective_since = compute_effective_since(prev_wm, self.lookback_minutes)

        self._logger.info(
            "ingestion_entity_started",
            run_id=run_id,
            entity=entity_name,
            source_type=adapter.source_type,
            watermark_before=prev_wm.isoformat() if prev_wm else None,
            effective_since=effective_since.isoformat() if effective_since else None,
        )

        raw_rows = adapter.extract(entity_name, since=effective_since)
        valid_rows: list[dict[str, Any]] = []
        invalid_rows: list[dict[str, Any]] = []
        sample_errors: list[dict[str, Any]] = []

        for idx, raw in enumerate(raw_rows):
            try:
                validated = spec.model.model_validate(raw)
                valid_rows.append(validated.model_dump())
            except ValidationError as exc:
                clean_errors = json.loads(exc.json())
                invalid_rows.append({"row_index": idx, "raw": raw, "errors": clean_errors})
                if len(sample_errors) < 5:
                    sample_errors.append({"row_index": idx, "errors": clean_errors})

        if invalid_rows:
            if self.quarantine_invalid:
                q_path = self.landing_writer.write_quarantine(entity_name, run_id, invalid_rows)
                self._logger.warning(
                    "ingestion_records_quarantined",
                    run_id=run_id,
                    entity=entity_name,
                    invalid_count=len(invalid_rows),
                    quarantine_path=str(q_path),
                )
            else:
                raise SchemaValidationError(
                    entity_name=entity_name,
                    invalid_count=len(invalid_rows),
                    sample_errors=sample_errors,
                )

        write_stats = self.landing_writer.upsert_records(
            spec=spec,
            records=valid_rows,
            run_id=run_id,
            source_type=adapter.source_type,
        )

        new_wm = prev_wm
        if write_stats.max_watermark is not None:
            if new_wm is None or write_stats.max_watermark > new_wm:
                new_wm = write_stats.max_watermark

        if new_wm is not None and (
            prev_wm is None or new_wm > prev_wm or write_stats.records_new_or_updated > 0
        ):
            self.watermark_store.upsert_watermark(
                WatermarkState(
                    pipeline_name=self.pipeline_name,
                    entity_name=entity_name,
                    watermark_column=spec.watermark_column,
                    watermark_value=new_wm,
                    last_run_id=run_id,
                    records_processed=write_stats.records_new_or_updated,
                    updated_at=datetime.now(UTC),
                )
            )

        result = EntityIngestionResult(
            entity_name=entity_name,
            source_type=adapter.source_type,
            run_id=run_id,
            records_read=len(raw_rows),
            records_valid=len(valid_rows),
            records_invalid=len(invalid_rows),
            records_new_or_updated=write_stats.records_new_or_updated,
            duplicates_skipped=write_stats.duplicates_skipped,
            total_landing_records=write_stats.total_landing_records,
            watermark_before=prev_wm.isoformat() if prev_wm else None,
            watermark_after=new_wm.isoformat() if new_wm else None,
            landing_path=str(write_stats.landing_path),
        )
        self._logger.info("ingestion_entity_completed", **result.to_dict())
        return result

    def run(
        self,
        entities: list[str] | None = None,
        full_refresh: bool = False,
        run_id: str | None = None,
    ) -> list[EntityIngestionResult]:
        active_run_id = run_id or f"ing_{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
        target_entities = entities or list(self.adapters.keys())
        started_at = datetime.now(UTC)

        self._record_pipeline_run(
            run_id=active_run_id,
            status="running",
            started_at=started_at,
            finished_at=None,
            records_read=0,
            records_written=0,
            metadata={"entities": target_entities, "full_refresh": full_refresh},
        )

        results: list[EntityIngestionResult] = []
        try:
            for entity in target_entities:
                results.append(
                    self.ingest_entity(entity, run_id=active_run_id, full_refresh=full_refresh)
                )
            total_read = sum(r.records_read for r in results)
            total_written = sum(r.records_new_or_updated for r in results)
            self._record_pipeline_run(
                run_id=active_run_id,
                status="succeeded",
                started_at=started_at,
                finished_at=datetime.now(UTC),
                records_read=total_read,
                records_written=total_written,
                metadata={"entities": [r.to_dict() for r in results]},
            )
            return results
        except Exception as exc:
            self._record_pipeline_run(
                run_id=active_run_id,
                status="failed",
                started_at=started_at,
                finished_at=datetime.now(UTC),
                records_read=sum(r.records_read for r in results),
                records_written=sum(r.records_new_or_updated for r in results),
                error_message=str(exc),
            )
            self._logger.error("ingestion_pipeline_failed", run_id=active_run_id, error=str(exc))
            raise
