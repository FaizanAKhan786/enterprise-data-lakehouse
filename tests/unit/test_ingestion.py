"""Unit tests for Day 2 contracts, adapters, watermarks, and idempotent ingestion."""

from __future__ import annotations

import csv
import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from pydantic import ValidationError

from ingestion.adapters import CsvSourceAdapter, JsonlSourceAdapter, RestApiSourceAdapter
from ingestion.contracts import CustomerRecord, OrderRecord, PaymentRecord
from ingestion.exceptions import SchemaValidationError, SourceConnectionError
from ingestion.pipeline import IncrementalIngestionPipeline
from ingestion.watermarks import JsonWatermarkStore, WatermarkState, compute_effective_since
from scripts.generate_dataset import generate_dataset
from scripts.simulate_incremental_batch import simulate_incremental_batch


@pytest.mark.unit
def test_contracts_enforce_utc_currency_and_order_totals() -> None:
    cust = CustomerRecord.model_validate(
        {
            "customer_id": "c-1",
            "email": "ALICE@Example.COM",
            "first_name": "Alice",
            "last_name": "Smith",
            "country": "QA",
            "city": "Doha",
            "segment": "vip",
            "signup_date": "2026-03-01",
            "is_active": "true",
            "created_at": "2026-03-01T10:00:00",
            "updated_at": "2026-03-01T12:00:00+03:00",
        }
    )
    assert cust.email == "alice@example.com"
    assert cust.is_active is True
    assert cust.created_at.tzinfo == UTC
    assert cust.updated_at.hour == 9  # 12:00+03:00 -> 09:00Z

    pay = PaymentRecord.model_validate(
        {
            "payment_id": "p-1",
            "order_id": "o-1",
            "payment_method": "card",
            "payment_status": "captured",
            "amount": "99.995",
            "currency": "usd",
            "transaction_ref": "TX-1",
            "paid_at": "",
            "updated_at": "2026-03-01T10:00:00Z",
        }
    )
    assert pay.amount == Decimal("100.00")
    assert pay.currency == "USD"
    assert pay.paid_at is None

    with pytest.raises(ValidationError):
        OrderRecord.model_validate(
            {
                "order_id": "o-bad",
                "customer_id": "c-1",
                "order_status": "completed",
                "order_channel": "web",
                "currency": "USD",
                "subtotal_amount": "100.00",
                "discount_amount": "10.00",
                "tax_amount": "4.50",
                "total_amount": "50.00",  # inconsistent total
                "shipping_country": "QA",
                "order_timestamp": "2026-03-01T10:00:00Z",
                "updated_at": "2026-03-01T10:00:00Z",
            }
        )


@pytest.mark.unit
def test_csv_and_jsonl_adapters_incremental_filtering(tmp_path: Path) -> None:
    generate_dataset(output_dir=tmp_path, total_scale=200, seed=42)
    csv_adapter = CsvSourceAdapter(tmp_path)
    jsonl_adapter = JsonlSourceAdapter(tmp_path)

    all_orders = csv_adapter.extract("orders")
    all_payments = jsonl_adapter.extract("payments")
    assert len(all_orders) > 0
    assert len(all_payments) > 0

    future_cutoff = datetime(2030, 1, 1, tzinfo=UTC)
    assert csv_adapter.extract("orders", since=future_cutoff) == []
    assert jsonl_adapter.extract("payments", since=future_cutoff) == []

    missing_adapter = CsvSourceAdapter(tmp_path / "does_not_exist")
    with pytest.raises(SourceConnectionError):
        missing_adapter.extract("orders")


@pytest.mark.unit
def test_rest_api_adapter_with_mock_fetcher_and_error() -> None:
    def fake_fetcher(url: str, timeout: int) -> dict:
        return {
            "base_code": "USD",
            "time_last_update_unix": 1767225600,
            "rates": {"EUR": 0.92, "QAR": 3.64, "GBP": 0.79},
        }

    adapter = RestApiSourceAdapter(fetcher=fake_fetcher)
    rows = adapter.extract("fx_rates")
    assert len(rows) == 3
    assert {r["target_currency"] for r in rows} == {"EUR", "QAR", "GBP"}

    def broken_fetcher(url: str, timeout: int) -> dict:
        raise SourceConnectionError("simulated timeout")

    with pytest.raises(SourceConnectionError):
        RestApiSourceAdapter(fetcher=broken_fetcher).extract("fx_rates")


@pytest.mark.unit
def test_json_watermark_store_roundtrip_and_lookback(tmp_path: Path) -> None:
    ckpt = tmp_path / "checkpoints" / "wm.json"
    store = JsonWatermarkStore(ckpt)
    assert store.get_watermark("pipe", "orders") is None

    ts = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    store.upsert_watermark(
        WatermarkState(
            pipeline_name="pipe",
            entity_name="orders",
            watermark_column="updated_at",
            watermark_value=ts,
            last_run_id="run-1",
            records_processed=10,
            updated_at=ts,
        )
    )
    loaded = store.get_watermark("pipe", "orders")
    assert loaded is not None
    assert loaded.watermark_value == ts
    assert compute_effective_since(ts, lookback_minutes=60) == ts - timedelta(minutes=60)


@pytest.mark.unit
def test_pipeline_double_run_idempotency_and_late_updates(tmp_path: Path) -> None:
    src_dir = tmp_path / "source"
    land_dir = tmp_path / "landing"
    ckpt_path = tmp_path / "checkpoints" / "wm.json"

    manifest = generate_dataset(output_dir=src_dir, total_scale=300, seed=42)
    pipeline = IncrementalIngestionPipeline.from_settings(
        source_mode="files",
        source_dir=src_dir,
        landing_dir=land_dir,
        checkpoint_path=ckpt_path,
        postgres_dsn=None,
        lookback_minutes=60,
    )

    # Run 1: initial full extraction
    run1_results = pipeline.run(run_id="run-1")
    run1_by_entity = {r.entity_name: r for r in run1_results}
    for entity, expected_count in manifest["counts"].items():
        if entity == "total_records":
            continue
        assert run1_by_entity[entity].records_new_or_updated == expected_count
        assert run1_by_entity[entity].total_landing_records == expected_count
        assert run1_by_entity[entity].watermark_after is not None

    # Run 2: immediate re-run with 60m overlap window -> zero duplicates written
    run2_results = pipeline.run(run_id="run-2")
    for res in run2_results:
        assert res.records_new_or_updated == 0
        assert res.total_landing_records == run1_by_entity[res.entity_name].total_landing_records
        assert res.duplicates_skipped == res.records_read

    # Verify actual landing file line count for orders matches manifest count
    orders_landing = land_dir / "orders" / "records.jsonl"
    landing_orders = [json.loads(line) for line in orders_landing.read_text(encoding="utf-8").splitlines()]
    assert len(landing_orders) == manifest["counts"]["orders"]

    # Run 3: mutate an existing order (late update) + append 1 brand-new order
    orders_csv = src_dir / "orders.csv"
    with orders_csv.open("r", newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
        fieldnames = list(rows[0].keys())

    max_wm = max(datetime.fromisoformat(r["updated_at"]) for r in rows)
    updated_order_id = rows[0]["order_id"]
    rows[0]["order_status"] = "refunded"
    rows[0]["updated_at"] = (max_wm + timedelta(hours=2)).isoformat()

    new_order = dict(rows[0])
    new_order["order_id"] = "00000000-0000-4000-8000-000000009999"
    new_order["order_status"] = "completed"
    new_order["updated_at"] = (max_wm + timedelta(hours=3)).isoformat()
    rows.append(new_order)

    with orders_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    run3_results = pipeline.run(entities=["orders"], run_id="run-3")
    orders_res = run3_results[0]
    assert orders_res.records_new_or_updated == 2
    assert orders_res.total_landing_records == manifest["counts"]["orders"] + 1

    final_orders = {
        row["order_id"]: row
        for row in (
            json.loads(line)
            for line in orders_landing.read_text(encoding="utf-8").splitlines()
        )
    }
    assert len(final_orders) == manifest["counts"]["orders"] + 1
    assert final_orders[updated_order_id]["order_status"] == "refunded"
    assert final_orders["00000000-0000-4000-8000-000000009999"]["order_status"] == "completed"


@pytest.mark.unit
def test_pipeline_schema_error_strict_and_quarantine(tmp_path: Path) -> None:
    src_dir = tmp_path / "source"
    generate_dataset(output_dir=src_dir, total_scale=120, seed=7)

    # Corrupt one customer row with invalid email
    cust_csv = src_dir / "customers.csv"
    with cust_csv.open("r", newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
        fieldnames = list(rows[0].keys())
    rows[0]["email"] = "not-an-email"
    with cust_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    strict_pipeline = IncrementalIngestionPipeline.from_settings(
        source_mode="files",
        source_dir=src_dir,
        landing_dir=tmp_path / "landing_strict",
        checkpoint_path=tmp_path / "ckpt_strict.json",
        quarantine_invalid=False,
    )
    with pytest.raises(SchemaValidationError) as exc_info:
        strict_pipeline.run(entities=["customers"], run_id="strict-1")
    assert exc_info.value.invalid_count == 1

    quarantine_dir = tmp_path / "landing_q"
    q_pipeline = IncrementalIngestionPipeline.from_settings(
        source_mode="files",
        source_dir=src_dir,
        landing_dir=quarantine_dir,
        checkpoint_path=tmp_path / "ckpt_q.json",
        quarantine_invalid=True,
    )
    res = q_pipeline.run(entities=["customers"], run_id="q-1")[0]
    assert res.records_invalid == 1
    assert res.records_valid == len(rows) - 1
    assert (quarantine_dir / "_quarantine" / "customers_q-1.jsonl").exists()


@pytest.mark.unit
def test_run_manifest_and_incremental_simulator(tmp_path: Path) -> None:
    src_dir = tmp_path / "src"
    land_dir = tmp_path / "land"
    ckpt_path = tmp_path / "ckpt.json"

    manifest = generate_dataset(output_dir=src_dir, total_scale=200, seed=42)
    pipeline = IncrementalIngestionPipeline.from_settings(
        source_mode="files",
        source_dir=src_dir,
        landing_dir=land_dir,
        checkpoint_path=ckpt_path,
        lookback_minutes=60,
    )

    pipeline.run(run_id="sim-run-1")
    run1_manifest = json.loads((land_dir / "_runs" / "sim-run-1.json").read_text(encoding="utf-8"))
    assert run1_manifest["status"] == "succeeded"
    assert run1_manifest["records_written"] == manifest["counts"]["total_records"]

    sim_summary = simulate_incremental_batch(
        source_dir=src_dir,
        updates_count=3,
        new_orders_count=5,
        seed=99,
    )
    assert sim_summary["updated_orders"] == 3
    assert sim_summary["new_orders"] == 5

    run2_by_entity = {r.entity_name: r for r in pipeline.run(run_id="sim-run-2")}
    assert run2_by_entity["orders"].records_new_or_updated == 8
    assert run2_by_entity["orders"].total_landing_records == manifest["counts"]["orders"] + 5
    assert run2_by_entity["payments"].records_new_or_updated == 5
    assert run2_by_entity["events"].records_new_or_updated == 5

    # Run 3 immediately after -> 0 changes
    run3_by_entity = {r.entity_name: r for r in pipeline.run(run_id="sim-run-3")}
    assert all(r.records_new_or_updated == 0 for r in run3_by_entity.values())
