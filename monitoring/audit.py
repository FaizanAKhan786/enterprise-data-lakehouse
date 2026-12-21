"""Pipeline audit log persistence and SLA freshness monitoring."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class AuditRunRecord:
    """Standardized audit record for any pipeline stage."""

    run_id: str
    pipeline_name: str
    stage: str
    status: str
    started_at: str
    finished_at: str
    duration_ms: int
    records_read: int
    records_inserted: int
    records_updated: int
    records_rejected: int
    records_published: int
    failure_cause: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def record_stage_audit(audit_dir: Path, record: AuditRunRecord) -> Path:
    """Append an audit record to JSONL ledger and write latest snapshot."""
    audit_dir.mkdir(parents=True, exist_ok=True)
    ledger_path = audit_dir / "pipeline_audit_log.jsonl"
    with ledger_path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record.to_dict()) + "\n")
    (audit_dir / f"{record.run_id}_{record.stage}.json").write_text(
        json.dumps(record.to_dict(), indent=2), encoding="utf-8"
    )
    return ledger_path


def load_audit_history(audit_dir: Path) -> list[dict[str, Any]]:
    """Read all persisted stage audit records."""
    ledger_path = audit_dir / "pipeline_audit_log.jsonl"
    if not ledger_path.exists():
        return []
    return [
        json.loads(line)
        for line in ledger_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


def evaluate_dataset_freshness(
    metadata_paths: dict[str, Path],
    warn_after_hours: float = 24.0,
    error_after_hours: float = 72.0,
    now_utc: datetime | None = None,
) -> list[dict[str, Any]]:
    """Evaluate freshness SLAs across landing or staging metadata files."""
    reference_now = (now_utc or datetime.now(UTC)).astimezone(UTC)
    results: list[dict[str, Any]] = []
    for dataset_name, meta_path in metadata_paths.items():
        if not meta_path.exists():
            results.append(
                {
                    "dataset": dataset_name,
                    "status": "error",
                    "age_hours": None,
                    "reason": f"Metadata missing: {meta_path}",
                }
            )
            continue
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        raw_ts = meta.get("updated_at") or meta.get("exported_at") or meta.get("max_watermark")
        if not raw_ts:
            results.append(
                {
                    "dataset": dataset_name,
                    "status": "error",
                    "age_hours": None,
                    "reason": "Missing timestamp field in metadata",
                }
            )
            continue
        cleaned = str(raw_ts).replace("Z", "+00:00")
        loaded_at = datetime.fromisoformat(cleaned).astimezone(UTC)
        age_hours = round((reference_now - loaded_at).total_seconds() / 3600.0, 3)
        if age_hours >= error_after_hours:
            status = "error"
        elif age_hours >= warn_after_hours:
            status = "warn"
        else:
            status = "pass"
        results.append(
            {
                "dataset": dataset_name,
                "status": status,
                "age_hours": age_hours,
                "loaded_at": loaded_at.isoformat(),
            }
        )
    return results


def summarize_audit_history(audit_dir: Path) -> dict[str, Any]:
    """Aggregate pipeline audit ledger metrics per stage and overall."""
    records = load_audit_history(audit_dir)
    if not records:
        return {
            "total_runs": 0,
            "failed_runs": 0,
            "stages": {},
        }

    stages: dict[str, dict[str, Any]] = {}
    failed_runs = 0
    for rec in records:
        stage = str(rec.get("stage", "unknown"))
        status = str(rec.get("status", "unknown"))
        if status.lower() in {"failed", "error"}:
            failed_runs += 1

        bucket = stages.setdefault(
            stage,
            {
                "runs": 0,
                "failed": 0,
                "records_read": 0,
                "records_inserted": 0,
                "records_updated": 0,
                "records_rejected": 0,
                "records_published": 0,
                "total_duration_ms": 0,
                "last_status": status,
                "last_run_id": rec.get("run_id"),
            },
        )
        bucket["runs"] += 1
        if status.lower() in {"failed", "error"}:
            bucket["failed"] += 1
        for metric in (
            "records_read",
            "records_inserted",
            "records_updated",
            "records_rejected",
            "records_published",
        ):
            bucket[metric] += int(rec.get(metric, 0) or 0)
        bucket["total_duration_ms"] += int(rec.get("duration_ms", 0) or 0)
        bucket["last_status"] = status
        bucket["last_run_id"] = rec.get("run_id")

    for bucket in stages.values():
        runs = bucket["runs"]
        bucket["avg_duration_ms"] = round(bucket["total_duration_ms"] / runs, 2) if runs else 0.0

    return {
        "total_runs": len(records),
        "failed_runs": failed_runs,
        "stages": stages,
    }
