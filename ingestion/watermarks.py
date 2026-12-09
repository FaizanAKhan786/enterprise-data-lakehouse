"""Persisted incremental watermark and checkpoint management."""

from __future__ import annotations

import json
import os
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg

from config import get_logger
from ingestion.contracts import _parse_utc_datetime
from ingestion.exceptions import CheckpointError


@dataclass(frozen=True)
class WatermarkState:
    """Represents the latest persisted extraction watermark for an entity."""

    pipeline_name: str
    entity_name: str
    watermark_column: str
    watermark_value: datetime
    last_run_id: str
    records_processed: int
    updated_at: datetime

    def to_dict(self) -> dict[str, Any]:
        return {
            "pipeline_name": self.pipeline_name,
            "entity_name": self.entity_name,
            "watermark_column": self.watermark_column,
            "watermark_value": self.watermark_value.astimezone(UTC).isoformat(),
            "last_run_id": self.last_run_id,
            "records_processed": self.records_processed,
            "updated_at": self.updated_at.astimezone(UTC).isoformat(),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> WatermarkState:
        return cls(
            pipeline_name=str(data["pipeline_name"]),
            entity_name=str(data["entity_name"]),
            watermark_column=str(data["watermark_column"]),
            watermark_value=_parse_utc_datetime(data["watermark_value"]),
            last_run_id=str(data["last_run_id"]),
            records_processed=int(data["records_processed"]),
            updated_at=_parse_utc_datetime(data["updated_at"]),
        )


def compute_effective_since(
    last_watermark: datetime | None,
    lookback_minutes: int = 60,
) -> datetime | None:
    """Return the lower-bound extraction timestamp including late-data lookback."""
    if last_watermark is None:
        return None
    if lookback_minutes < 0:
        raise ValueError("lookback_minutes must be >= 0")
    return last_watermark.astimezone(UTC) - timedelta(minutes=lookback_minutes)


class WatermarkStore(ABC):
    """Abstract interface for persisting incremental extraction watermarks."""

    @abstractmethod
    def get_watermark(self, pipeline_name: str, entity_name: str) -> WatermarkState | None:
        """Fetch persisted watermark state for a pipeline entity, if present."""

    @abstractmethod
    def upsert_watermark(self, state: WatermarkState) -> None:
        """Persist or advance the watermark state for a pipeline entity."""


class JsonWatermarkStore(WatermarkStore):
    """Atomic file-backed JSON checkpoint store."""

    def __init__(self, checkpoint_path: Path) -> None:
        self.checkpoint_path = checkpoint_path

    def _read_all(self) -> dict[str, dict[str, Any]]:
        if not self.checkpoint_path.exists():
            return {}
        try:
            raw = self.checkpoint_path.read_text(encoding="utf-8").strip()
            if not raw:
                return {}
            data = json.loads(raw)
            if not isinstance(data, dict):
                raise CheckpointError("Watermark checkpoint JSON root must be an object.")
            return data
        except (OSError, json.JSONDecodeError) as exc:
            raise CheckpointError(
                f"Failed to read watermark checkpoint file {self.checkpoint_path}: {exc}"
            ) from exc

    def _write_all(self, payload: dict[str, dict[str, Any]]) -> None:
        try:
            self.checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = self.checkpoint_path.with_suffix(".tmp")
            tmp_path.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
            os.replace(tmp_path, self.checkpoint_path)
        except OSError as exc:
            raise CheckpointError(
                f"Failed to write watermark checkpoint file {self.checkpoint_path}: {exc}"
            ) from exc

    def get_watermark(self, pipeline_name: str, entity_name: str) -> WatermarkState | None:
        all_states = self._read_all()
        key = f"{pipeline_name}:{entity_name}"
        entry = all_states.get(key)
        if entry is None:
            return None
        return WatermarkState.from_dict(entry)

    def upsert_watermark(self, state: WatermarkState) -> None:
        all_states = self._read_all()
        key = f"{state.pipeline_name}:{state.entity_name}"
        all_states[key] = state.to_dict()
        self._write_all(all_states)


class PostgresWatermarkStore(WatermarkStore):
    """PostgreSQL `etl_audit.etl_watermarks` checkpoint store."""

    def __init__(self, dsn: str, schema: str = "etl_audit") -> None:
        self.dsn = dsn
        self.schema = schema

    def get_watermark(self, pipeline_name: str, entity_name: str) -> WatermarkState | None:
        try:
            with psycopg.connect(self.dsn, connect_timeout=5) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        f"""
                        SELECT pipeline_name, entity_name, watermark_column,
                               watermark_value, last_run_id, records_processed, updated_at
                        FROM {self.schema}.etl_watermarks
                        WHERE pipeline_name = %s AND entity_name = %s;
                        """,
                        (pipeline_name, entity_name),
                    )
                    row = cur.fetchone()
                    if row is None:
                        return None
                    return WatermarkState(
                        pipeline_name=row[0],
                        entity_name=row[1],
                        watermark_column=row[2],
                        watermark_value=row[3].astimezone(UTC),
                        last_run_id=row[4],
                        records_processed=int(row[5]),
                        updated_at=row[6].astimezone(UTC),
                    )
        except psycopg.Error as exc:
            raise CheckpointError(f"Failed to query PostgreSQL watermark: {exc}") from exc

    def upsert_watermark(self, state: WatermarkState) -> None:
        try:
            with psycopg.connect(self.dsn, connect_timeout=5) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        f"""
                        INSERT INTO {self.schema}.etl_watermarks (
                            pipeline_name, entity_name, watermark_column, watermark_value,
                            last_run_id, records_processed, updated_at
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (pipeline_name, entity_name) DO UPDATE SET
                            watermark_column = EXCLUDED.watermark_column,
                            watermark_value = GREATEST(
                                {self.schema}.etl_watermarks.watermark_value,
                                EXCLUDED.watermark_value
                            ),
                            last_run_id = EXCLUDED.last_run_id,
                            records_processed = EXCLUDED.records_processed,
                            updated_at = EXCLUDED.updated_at;
                        """,
                        (
                            state.pipeline_name,
                            state.entity_name,
                            state.watermark_column,
                            state.watermark_value.astimezone(UTC),
                            state.last_run_id,
                            state.records_processed,
                            state.updated_at.astimezone(UTC),
                        ),
                    )
                conn.commit()
        except psycopg.Error as exc:
            raise CheckpointError(f"Failed to upsert PostgreSQL watermark: {exc}") from exc


class CompositeWatermarkStore(WatermarkStore):
    """Persists checkpoints to local JSON and mirrors to PostgreSQL when available."""

    def __init__(
        self,
        json_store: JsonWatermarkStore,
        postgres_store: PostgresWatermarkStore | None = None,
        require_postgres: bool = False,
    ) -> None:
        self.json_store = json_store
        self.postgres_store = postgres_store
        self.require_postgres = require_postgres
        self._logger = get_logger(__name__)

    def get_watermark(self, pipeline_name: str, entity_name: str) -> WatermarkState | None:
        if self.postgres_store is not None:
            try:
                pg_state = self.postgres_store.get_watermark(pipeline_name, entity_name)
                if pg_state is not None:
                    return pg_state
            except CheckpointError as exc:
                if self.require_postgres:
                    raise
                self._logger.warning("postgres_watermark_read_fallback", error=str(exc))
        return self.json_store.get_watermark(pipeline_name, entity_name)

    def upsert_watermark(self, state: WatermarkState) -> None:
        self.json_store.upsert_watermark(state)
        if self.postgres_store is not None:
            try:
                self.postgres_store.upsert_watermark(state)
            except CheckpointError as exc:
                if self.require_postgres:
                    raise
                self._logger.warning("postgres_watermark_write_fallback", error=str(exc))
