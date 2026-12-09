"""Idempotent raw landing zone writer with deduplication and quarantine support."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from ingestion.contracts import EntitySpec, _parse_utc_datetime


def _json_default(obj: Any) -> Any:
    if isinstance(obj, datetime):
        return obj.astimezone(UTC).isoformat()
    if isinstance(obj, Decimal):
        return str(obj)
    if isinstance(obj, Exception):
        return str(obj)
    if hasattr(obj, "isoformat"):
        return obj.isoformat()
    raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")


@dataclass(frozen=True)
class LandingWriteStats:
    """Statistics produced by an idempotent landing upsert."""

    records_new_or_updated: int
    duplicates_skipped: int
    total_landing_records: int
    landing_path: Path
    max_watermark: datetime | None


class IdempotentLandingWriter:
    """Writes validated records into partitioned-by-entity landing JSONL without duplicates."""

    def __init__(self, landing_dir: Path) -> None:
        self.landing_dir = landing_dir

    def upsert_records(
        self,
        spec: EntitySpec,
        records: list[dict[str, Any]],
        run_id: str,
        source_type: str,
    ) -> LandingWriteStats:
        entity_dir = self.landing_dir / spec.name
        entity_dir.mkdir(parents=True, exist_ok=True)
        records_path = entity_dir / "records.jsonl"
        metadata_path = entity_dir / "_metadata.json"

        existing: dict[str, dict[str, Any]] = {}
        if records_path.exists():
            raw = records_path.read_text(encoding="utf-8").strip()
            if raw:
                for line in raw.splitlines():
                    if not line.strip():
                        continue
                    row = json.loads(line)
                    existing[str(row[spec.primary_key])] = row

        ingested_at = datetime.now(UTC).isoformat()
        new_or_updated = 0
        duplicates_skipped = 0
        max_watermark: datetime | None = None

        for record in records:
            normalized = json.loads(json.dumps(record, default=_json_default))
            normalized["_ingested_at"] = ingested_at
            normalized["_run_id"] = run_id
            normalized["_source_type"] = source_type

            pk_val = str(normalized[spec.primary_key])
            wm_dt = _parse_utc_datetime(normalized[spec.watermark_column])
            if max_watermark is None or wm_dt > max_watermark:
                max_watermark = wm_dt

            prev = existing.get(pk_val)
            if prev is None:
                existing[pk_val] = normalized
                new_or_updated += 1
                continue

            prev_wm_dt = _parse_utc_datetime(prev[spec.watermark_column])
            # Compare business fields only (ignore audit metadata)
            prev_business = {k: v for k, v in prev.items() if not k.startswith("_")}
            curr_business = {k: v for k, v in normalized.items() if not k.startswith("_")}
            if wm_dt > prev_wm_dt or (wm_dt == prev_wm_dt and curr_business != prev_business):
                existing[pk_val] = normalized
                new_or_updated += 1
            else:
                duplicates_skipped += 1

        if new_or_updated > 0 or not records_path.exists():
            tmp_records = records_path.with_suffix(".tmp")
            with tmp_records.open("w", encoding="utf-8") as handle:
                for row in existing.values():
                    handle.write(json.dumps(row, sort_keys=True) + "\n")
            os.replace(tmp_records, records_path)

        # Compute overall landing watermark across stored rows if current batch was empty
        if max_watermark is None and existing:
            for row in existing.values():
                wm_dt = _parse_utc_datetime(row[spec.watermark_column])
                if max_watermark is None or wm_dt > max_watermark:
                    max_watermark = wm_dt

        meta = {
            "entity_name": spec.name,
            "primary_key": spec.primary_key,
            "watermark_column": spec.watermark_column,
            "last_run_id": run_id,
            "last_source_type": source_type,
            "total_records": len(existing),
            "last_records_new_or_updated": new_or_updated,
            "last_duplicates_skipped": duplicates_skipped,
            "max_watermark": max_watermark.isoformat() if max_watermark else None,
            "updated_at": ingested_at,
        }
        tmp_meta = metadata_path.with_suffix(".tmp")
        tmp_meta.write_text(json.dumps(meta, indent=2), encoding="utf-8")
        os.replace(tmp_meta, metadata_path)

        return LandingWriteStats(
            records_new_or_updated=new_or_updated,
            duplicates_skipped=duplicates_skipped,
            total_landing_records=len(existing),
            landing_path=records_path,
            max_watermark=max_watermark,
        )

    def write_quarantine(
        self,
        entity_name: str,
        run_id: str,
        invalid_records: list[dict[str, Any]],
    ) -> Path | None:
        if not invalid_records:
            return None
        q_dir = self.landing_dir / "_quarantine"
        q_dir.mkdir(parents=True, exist_ok=True)
        q_path = q_dir / f"{entity_name}_{run_id}.jsonl"
        with q_path.open("w", encoding="utf-8") as handle:
            for item in invalid_records:
                handle.write(json.dumps(item, default=_json_default) + "\n")
        return q_path
