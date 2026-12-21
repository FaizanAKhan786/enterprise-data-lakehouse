"""Unit tests for pipeline audit summary aggregation and monitoring CLI."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from monitoring import AuditRunRecord, record_stage_audit, summarize_audit_history
from monitoring.cli import main as monitoring_cli_main
from monitoring.cli import run_monitoring_report


@pytest.mark.unit
def test_summarize_audit_history_handles_empty_and_mixed_runs(tmp_path: Path) -> None:
    audit_dir = tmp_path / "audit"
    assert summarize_audit_history(audit_dir) == {
        "total_runs": 0,
        "failed_runs": 0,
        "stages": {},
    }

    record_stage_audit(
        audit_dir,
        AuditRunRecord(
            run_id="r1",
            pipeline_name="retail_etl",
            stage="ingestion",
            status="succeeded",
            started_at="2026-12-16T08:00:00+00:00",
            finished_at="2026-12-16T08:00:02+00:00",
            duration_ms=2000,
            records_read=100,
            records_inserted=95,
            records_updated=5,
            records_rejected=0,
            records_published=100,
        ),
    )
    record_stage_audit(
        audit_dir,
        AuditRunRecord(
            run_id="r2",
            pipeline_name="retail_etl",
            stage="ingestion",
            status="failed",
            started_at="2026-12-16T09:00:00+00:00",
            finished_at="2026-12-16T09:00:01+00:00",
            duration_ms=1000,
            records_read=20,
            records_inserted=0,
            records_updated=0,
            records_rejected=2,
            records_published=0,
            failure_cause="transient error",
        ),
    )

    summary = summarize_audit_history(audit_dir)
    assert summary["total_runs"] == 2
    assert summary["failed_runs"] == 1
    ing = summary["stages"]["ingestion"]
    assert ing["runs"] == 2
    assert ing["failed"] == 1
    assert ing["records_read"] == 120
    assert ing["records_rejected"] == 2
    assert ing["avg_duration_ms"] == 1500.0
    assert ing["last_status"] == "failed"


@pytest.mark.unit
def test_monitoring_cli_json_and_freshness_exit_codes(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    audit_dir = tmp_path / "audit"
    fresh_dir = tmp_path / "landing"
    (fresh_dir / "orders").mkdir(parents=True)
    stale_ts = (datetime.now(UTC) - timedelta(hours=96)).isoformat()
    (fresh_dir / "orders" / "_metadata.json").write_text(
        json.dumps({"updated_at": stale_ts}),
        encoding="utf-8",
    )

    record_stage_audit(
        audit_dir,
        AuditRunRecord(
            run_id="r-ok",
            pipeline_name="retail_etl",
            stage="gold",
            status="succeeded",
            started_at="2026-12-20T08:00:00+00:00",
            finished_at="2026-12-20T08:00:04+00:00",
            duration_ms=4000,
            records_read=50,
            records_inserted=50,
            records_updated=0,
            records_rejected=0,
            records_published=50,
        ),
    )

    report = run_monitoring_report(audit_dir=audit_dir, freshness_dir=fresh_dir)
    assert report["healthy"] is False
    assert report["freshness"][0]["dataset"] == "orders"
    assert report["freshness"][0]["status"] == "error"

    rc_fail = monitoring_cli_main(
        [
            "--audit-dir",
            str(audit_dir),
            "--freshness-dir",
            str(fresh_dir),
            "--fail-on-error",
            "--json",
        ]
    )
    assert rc_fail == 1
    out = json.loads(capsys.readouterr().out)
    assert out["audit"]["total_runs"] == 1

    rc_text = monitoring_cli_main(["--audit-dir", str(audit_dir)])
    assert rc_text == 0
    text_out = capsys.readouterr().out
    assert "Audit runs: 1 | Failed: 0" in text_out
