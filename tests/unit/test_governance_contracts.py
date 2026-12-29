"""Unit tests for governance data contracts alignment and runtime validation."""

from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest

from governance.validator import validate_contract_alignment, validate_dataset_contracts
from monitoring.cli import main as monitoring_cli_main


@pytest.mark.unit
def test_governance_contracts_align_and_pass_sample_data() -> None:
    alignment_errors = validate_contract_alignment()
    assert alignment_errors == []

    report = validate_dataset_contracts(Path("data/sample"))
    assert report["passed"] is True
    assert report["violation_count"] == 0
    assert report["checked_entities"]["orders"] > 0
    assert report["checked_entities"]["customers"] > 0
    assert report["checked_entities"]["products"] > 0
    assert report["checked_entities"]["order_items"] > 0


@pytest.mark.unit
def test_governance_validator_catches_injected_violations(tmp_path: Path) -> None:
    sample_dir = tmp_path / "bad_sample"
    sample_dir.mkdir(parents=True)

    with (sample_dir / "customers.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["customer_id", "email", "updated_at"])
        writer.writeheader()
        writer.writerow({"customer_id": "c-1", "email": "a@example.com", "updated_at": "2026-12-01T00:00:00Z"})
        writer.writerow({"customer_id": "c-1", "email": "b@example.com", "updated_at": "2026-12-01T00:00:00Z"})

    with (sample_dir / "orders.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=[
                "order_id",
                "currency",
                "subtotal_amount",
                "discount_amount",
                "tax_amount",
                "total_amount",
            ],
        )
        writer.writeheader()
        writer.writerow(
            {
                "order_id": "o-1",
                "currency": "XXX",
                "subtotal_amount": "100.00",
                "discount_amount": "10.00",
                "tax_amount": "5.00",
                "total_amount": "99.00",
            }
        )

    (sample_dir / "payments.jsonl").write_text(
        json.dumps(
            {
                "payment_id": "p-1",
                "currency": "USD",
                "amount": "-5.00",
                "payment_status": "bogus",
            }
        )
        + "\n",
        encoding="utf-8",
    )

    with (sample_dir / "products.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=["product_id", "currency", "unit_price", "cost_price"],
        )
        writer.writeheader()
        writer.writerow(
            {
                "product_id": "prod-1",
                "currency": "USD",
                "unit_price": "10.00",
                "cost_price": "25.00",
            }
        )

    with (sample_dir / "order_items.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=["order_item_id", "quantity", "unit_price", "discount_amount", "line_total"],
        )
        writer.writeheader()
        writer.writerow(
            {
                "order_item_id": "oi-1",
                "quantity": "2",
                "unit_price": "20.00",
                "discount_amount": "0.00",
                "line_total": "99.00",
            }
        )

    report = validate_dataset_contracts(sample_dir)
    assert report["passed"] is False
    assert report["violation_count"] == 7
    joined = "\n".join(report["violations"])
    assert "duplicate primary key" in joined
    assert "invalid currency" in joined
    assert "arithmetic mismatch" in joined
    assert "negative payment amount" in joined
    assert "invalid payment_status" in joined
    assert "below cost_price" in joined
    assert "line_total mismatch" in joined

    rc = monitoring_cli_main(
        [
            "--audit-dir",
            str(tmp_path / "audit"),
            "--validate-contracts",
            "--data-dir",
            str(sample_dir),
            "--fail-on-error",
        ]
    )
    assert rc == 1
