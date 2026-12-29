"""Runtime validation of governance data contracts against schemas and sample datasets."""

from __future__ import annotations

import csv
import json
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import yaml

from ingestion.contracts import ENTITY_SPECS, VALID_CURRENCY_CODES


def load_data_contracts(contracts_path: Path = Path("governance/data_contracts.yaml")) -> dict[str, Any]:
    """Load YAML data contract definitions."""
    return yaml.safe_load(contracts_path.read_text(encoding="utf-8"))


def _read_entity_rows(data_dir: Path, filename: str) -> list[dict[str, Any]]:
    path = data_dir / filename
    if not path.exists():
        return []
    if path.suffix == ".csv":
        with path.open("r", encoding="utf-8", newline="") as handle:
            return list(csv.DictReader(handle))
    if path.suffix == ".jsonl":
        return [
            json.loads(line)
            for line in path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
    return []


def validate_contract_alignment(
    contracts_path: Path = Path("governance/data_contracts.yaml"),
    dictionary_path: Path = Path("governance/data_dictionary.csv"),
) -> list[str]:
    """Verify governance contracts align with Pydantic entity specs and data dictionary."""
    errors: list[str] = []
    doc = load_data_contracts(contracts_path)
    contracts = doc.get("contracts", {})
    if not contracts:
        return ["No contracts defined in governance/data_contracts.yaml"]

    dict_columns: set[tuple[str, str]] = set()
    if dictionary_path.exists():
        with dictionary_path.open("r", encoding="utf-8", newline="") as handle:
            for row in csv.DictReader(handle):
                dict_columns.add((row["table_name"], row["column_name"]))

    for entity, spec in contracts.items():
        if entity not in ENTITY_SPECS:
            errors.append(f"Contract entity {entity!r} missing from ingestion.contracts.ENTITY_SPECS")
            continue
        entity_spec = ENTITY_SPECS[entity]
        model_fields = set(entity_spec.model.model_fields.keys())
        pk = spec.get("primary_key")
        wm = spec.get("watermark_column")
        if pk != entity_spec.primary_key:
            errors.append(f"{entity}: primary_key mismatch ({pk!r} != {entity_spec.primary_key!r})")
        if wm != entity_spec.watermark_column:
            errors.append(f"{entity}: watermark_column mismatch ({wm!r} != {entity_spec.watermark_column!r})")
        for pii_col in spec.get("pii_columns", []):
            if pii_col not in model_fields:
                errors.append(f"{entity}: PII column {pii_col!r} missing from {entity_spec.model.__name__}")
        if dictionary_path.exists() and pk and (entity, pk) not in dict_columns:
            errors.append(f"{entity}: primary key {pk!r} missing from data_dictionary.csv")

    return errors


def _validate_decimal(value: Any, field: str, entity: str, idx: int) -> Decimal | None:
    try:
        dec = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    if dec < Decimal("0.00"):
        return None
    return dec


def validate_dataset_contracts(
    data_dir: Path,
    contracts_path: Path = Path("governance/data_contracts.yaml"),
    dictionary_path: Path = Path("governance/data_dictionary.csv"),
) -> dict[str, Any]:
    """Validate dataset files against declarative governance contract invariants."""
    alignment_errors = validate_contract_alignment(contracts_path, dictionary_path)
    doc = load_data_contracts(contracts_path)
    contracts = doc.get("contracts", {})
    violations: list[str] = list(alignment_errors)
    checked_entities: dict[str, int] = {}

    for entity in contracts:
        if entity not in ENTITY_SPECS:
            continue
        entity_spec = ENTITY_SPECS[entity]
        rows = _read_entity_rows(data_dir, entity_spec.default_filename)
        checked_entities[entity] = len(rows)
        if not rows:
            continue

        pk = entity_spec.primary_key
        seen_pks: set[str] = set()
        for idx, row in enumerate(rows, start=1):
            pk_val = str(row.get(pk, "")).strip()
            if not pk_val:
                violations.append(f"{entity} row {idx}: missing primary key {pk}")
            elif pk_val in seen_pks:
                violations.append(f"{entity} row {idx}: duplicate primary key {pk}={pk_val}")
            else:
                seen_pks.add(pk_val)

            if entity in {"orders", "payments", "products"}:
                currency = str(row.get("currency", "")).strip().upper()
                if currency not in VALID_CURRENCY_CODES:
                    violations.append(f"{entity} row {idx}: invalid currency {currency!r}")

            if entity == "orders":
                subtotal = _validate_decimal(row.get("subtotal_amount"), "subtotal_amount", entity, idx)
                discount = _validate_decimal(row.get("discount_amount"), "discount_amount", entity, idx)
                tax = _validate_decimal(row.get("tax_amount"), "tax_amount", entity, idx)
                total = _validate_decimal(row.get("total_amount"), "total_amount", entity, idx)
                if None in (subtotal, discount, tax, total):
                    violations.append(f"orders row {idx}: negative or invalid monetary field")
                elif abs((subtotal - discount + tax) - total) > Decimal("0.02"):
                    violations.append(
                        f"orders row {idx}: arithmetic mismatch ({subtotal}-{discount}+{tax} != {total})"
                    )

            if entity == "payments":
                amt = _validate_decimal(row.get("amount"), "amount", entity, idx)
                if amt is None:
                    violations.append(f"payments row {idx}: invalid or negative payment amount")
                status = str(row.get("payment_status", "")).strip().lower()
                if status not in {"captured", "failed", "refunded"}:
                    violations.append(f"payments row {idx}: invalid payment_status {status!r}")

            if entity == "products":
                unit_price = _validate_decimal(row.get("unit_price"), "unit_price", entity, idx)
                cost_price = _validate_decimal(row.get("cost_price"), "cost_price", entity, idx)
                if None in (unit_price, cost_price):
                    violations.append(f"products row {idx}: negative or invalid price field")
                elif unit_price < cost_price:
                    violations.append(
                        f"products row {idx}: unit_price {unit_price} below cost_price {cost_price}"
                    )

            if entity == "order_items":
                unit_price = _validate_decimal(row.get("unit_price"), "unit_price", entity, idx)
                discount = _validate_decimal(row.get("discount_amount"), "discount_amount", entity, idx)
                line_total = _validate_decimal(row.get("line_total"), "line_total", entity, idx)
                try:
                    qty = int(row.get("quantity", 0))
                except (TypeError, ValueError):
                    qty = 0
                if qty <= 0 or None in (unit_price, discount, line_total):
                    violations.append(f"order_items row {idx}: invalid quantity or monetary field")
                elif abs((unit_price * qty - discount) - line_total) > Decimal("0.02"):
                    violations.append(
                        f"order_items row {idx}: line_total mismatch ({qty}*{unit_price}-{discount} != {line_total})"
                    )

    return {
        "passed": len(violations) == 0,
        "checked_entities": checked_entities,
        "violation_count": len(violations),
        "violations": violations,
    }
