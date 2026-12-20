"""CLI for inspecting pipeline audit logs and dataset freshness SLAs."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from monitoring.audit import evaluate_dataset_freshness, summarize_audit_history


def _discover_metadata_files(freshness_dir: Path) -> dict[str, Path]:
    if not freshness_dir.exists():
        return {}
    metadata_files: dict[str, Path] = {}
    for meta_path in sorted(freshness_dir.glob("*/*.json")):
        metadata_files[meta_path.parent.name] = meta_path
    for meta_path in sorted(freshness_dir.glob("*.json")):
        if meta_path.stem not in metadata_files:
            metadata_files[meta_path.stem] = meta_path
    return metadata_files


def run_monitoring_report(
    audit_dir: Path,
    freshness_dir: Path | None = None,
    warn_after_hours: float = 24.0,
    error_after_hours: float = 72.0,
) -> dict[str, Any]:
    """Build combined audit summary and optional freshness check report."""
    audit_summary = summarize_audit_history(audit_dir)
    freshness_checks: list[dict[str, Any]] = []
    if freshness_dir is not None:
        metadata_files = _discover_metadata_files(freshness_dir)
        freshness_checks = evaluate_dataset_freshness(
            metadata_files,
            warn_after_hours=warn_after_hours,
            error_after_hours=error_after_hours,
        )

    has_freshness_error = any(item["status"] == "error" for item in freshness_checks)
    return {
        "audit": audit_summary,
        "freshness": freshness_checks,
        "healthy": audit_summary["failed_runs"] == 0 and not has_freshness_error,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Inspect lakehouse pipeline audit logs and SLA freshness.")
    parser.add_argument("--audit-dir", type=Path, default=Path("data/checkpoints/audit"))
    parser.add_argument("--freshness-dir", type=Path, default=None)
    parser.add_argument("--warn-hours", type=float, default=24.0)
    parser.add_argument("--error-hours", type=float, default=72.0)
    parser.add_argument("--fail-on-error", action="store_true")
    parser.add_argument("--json", dest="as_json", action="store_true")
    args = parser.parse_args(argv)

    report = run_monitoring_report(
        audit_dir=args.audit_dir,
        freshness_dir=args.freshness_dir,
        warn_after_hours=args.warn_hours,
        error_after_hours=args.error_hours,
    )

    if args.as_json:
        print(json.dumps(report, indent=2))
    else:
        audit = report["audit"]
        print(f"Audit runs: {audit['total_runs']} | Failed: {audit['failed_runs']}")
        for stage, metrics in audit["stages"].items():
            print(
                f"  - {stage}: runs={metrics['runs']}, read={metrics['records_read']}, "
                f"published={metrics['records_published']}, rejected={metrics['records_rejected']}, "
                f"avg_ms={metrics['avg_duration_ms']}, last={metrics['last_status']}"
            )
        if report["freshness"]:
            print("Freshness checks:")
            for item in report["freshness"]:
                print(f"  - {item['dataset']}: {item['status']} (age_hours={item['age_hours']})")

    if args.fail_on_error and not report["healthy"]:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
