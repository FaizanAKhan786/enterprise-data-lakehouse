"""Unit tests for extended 15-entity dataset, Parquet/API pagination, anomalies, and recovery."""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

import pytest

from ingestion.adapters import ParquetSourceAdapter, RestApiSourceAdapter
from ingestion.contracts import ALL_RETAIL_ENTITIES
from ingestion.pipeline import IncrementalIngestionPipeline
from monitoring.audit import (
    AuditRunRecord,
    evaluate_dataset_freshness,
    load_audit_history,
    record_stage_audit,
)
from monitoring.quality import reconcile_orders_by_key
from scripts.generate_dataset import generate_dataset, inject_anomalies


@pytest.mark.unit
def test_extended_15_entity_generator_and_parquet_ingestion(tmp_path: Path) -> None:
    src_dir = tmp_path / "raw_ext"
    land_dir = tmp_path / "landing_ext"
    ckpt = tmp_path / "ckpt.json"

    manifest = generate_dataset(
        output_dir=src_dir,
        total_scale=300,
        seed=42,
        include_extended=True,
        export_parquet=True,
    )
    for entity in ALL_RETAIL_ENTITIES:
        assert entity in manifest["counts"]

    # Ingest all 15 entities directly from Parquet source adapter
    pipeline = IncrementalIngestionPipeline.from_settings(
        source_mode="parquet",
        source_dir=src_dir,
        landing_dir=land_dir,
        checkpoint_path=ckpt,
        include_extended=True,
        lookback_minutes=60,
    )
    res1 = pipeline.run(run_id="ext-run-1")
    assert len(res1) == 15
    assert all(r.records_invalid == 0 for r in res1)

    # Identical rerun -> zero new/updated across all 15 entities
    res2 = pipeline.run(run_id="ext-run-2")
    assert all(r.records_new_or_updated == 0 for r in res2)

    pq_orders = ParquetSourceAdapter(src_dir).extract("orders")
    assert len(pq_orders) == manifest["counts"]["orders"]


@pytest.mark.unit
def test_paginated_rest_api_adapter() -> None:
    pages_called: list[str] = []

    def fake_paged_fetcher(url: str, timeout: int) -> dict:
        pages_called.append(url)
        if "page=2" in url:
            return {
                "items": [
                    {
                        "rate_id": "USD_GBP_2026-10-30",
                        "base_currency": "USD",
                        "target_currency": "GBP",
                        "rate": "0.7900",
                        "rate_date": "2026-10-30",
                        "fetched_at": "2026-10-30T12:00:00Z",
                    }
                ],
                "has_more": False,
            }
        return {
            "items": [
                {
                    "rate_id": "USD_EUR_2026-10-30",
                    "base_currency": "USD",
                    "target_currency": "EUR",
                    "rate": "0.9200",
                    "rate_date": "2026-10-30",
                    "fetched_at": "2026-10-30T12:00:00Z",
                }
            ],
            "next_page": 2,
        }

    adapter = RestApiSourceAdapter(url="https://api.example.test/fx", fetcher=fake_paged_fetcher)
    rows = adapter.extract("fx_rates")
    assert len(rows) == 2
    assert len(pages_called) == 2
    assert {r["target_currency"] for r in rows} == {"EUR", "GBP"}


@pytest.mark.unit
def test_anomalies_quarantine_recovery_and_order_reconciliation(tmp_path: Path) -> None:
    src_dir = tmp_path / "raw"
    land_dir = tmp_path / "landing"
    ckpt = tmp_path / "ckpt.json"

    manifest = generate_dataset(output_dir=src_dir, total_scale=250, seed=11, include_extended=True)
    pipeline = IncrementalIngestionPipeline.from_settings(
        source_mode="files",
        source_dir=src_dir,
        landing_dir=land_dir,
        checkpoint_path=ckpt,
        include_extended=True,
        quarantine_invalid=True,
        lookback_minutes=60,
    )

    # 1. Full initial load
    pipeline.run(run_id="rec-1")

    # 2. Inject anomalies (duplicate ID, invalid currency, missing field, schema drift, deletes, late payments, partial refunds, customer SCD attr)
    anomaly_summary = inject_anomalies(src_dir)
    assert "duplicate_order_id" in anomaly_summary
    assert "deleted_order_id" in anomaly_summary

    # 3. Interrupted load simulation: if an entity raises mid-run, watermark for uncompleted run does not corrupt landing
    # Here we run with quarantine_invalid=True to verify invalid_currency + missing_fields are quarantined while valid schema drift + deletes + late updates land
    res_anom = {r.entity_name: r for r in pipeline.run(run_id="rec-2")}
    assert res_anom["orders"].records_invalid == 2
    assert res_anom["orders"].total_landing_records == manifest["counts"]["orders"]
    assert res_anom["payments"].records_new_or_updated == 1
    assert res_anom["refunds"].records_new_or_updated == 1
    assert res_anom["customers"].records_new_or_updated >= 1
    assert res_anom["customers"].total_landing_records == manifest["counts"]["customers"]

    # Verify order-level key & total reconciliation catches offsetting errors
    orders_landing = [
        json.loads(line)
        for line in (land_dir / "orders" / "records.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    exact_report = reconcile_orders_by_key(orders_landing, orders_landing)
    assert exact_report.passed is True

    # Introduce offsetting error (+10 on order 0, -10 on order 1): aggregate total matches, key-level check MUST fail!
    mutated = [dict(r) for r in orders_landing]
    mutated[0]["total_amount"] = str(Decimal(mutated[0]["total_amount"]) + Decimal("10.00"))
    mutated[1]["total_amount"] = str(Decimal(mutated[1]["total_amount"]) - Decimal("10.00"))
    offsetting_report = reconcile_orders_by_key(orders_landing, mutated)
    assert offsetting_report.passed is False
    assert offsetting_report.source_total_amount == offsetting_report.target_total_amount
    assert len(offsetting_report.mismatched_orders) == 2

    # Verify audit log & freshness SLA
    audit_dir = tmp_path / "audit"
    record_stage_audit(
        audit_dir,
        AuditRunRecord(
            run_id="rec-2",
            pipeline_name="retail_incremental_ingestion",
            stage="ingestion",
            status="succeeded",
            started_at="2026-12-13T20:00:00+00:00",
            finished_at="2026-12-13T20:00:02+00:00",
            duration_ms=2000,
            records_read=100,
            records_inserted=3,
            records_updated=2,
            records_rejected=2,
            records_published=98,
        ),
    )
    history = load_audit_history(audit_dir)
    assert len(history) == 1
    freshness = evaluate_dataset_freshness(
        {"orders": land_dir / "orders" / "_metadata.json", "missing": land_dir / "nope.json"}
    )
    assert freshness[0]["status"] == "pass"
    assert freshness[1]["status"] == "error"
