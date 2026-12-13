"""Order-level reconciliation and data quality verification utilities."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from decimal import Decimal
from typing import Any


@dataclass(frozen=True)
class OrderReconciliationReport:
    """Order-level comparison between source and target datasets."""

    source_count: int
    target_count: int
    missing_order_ids: list[str]
    extra_order_ids: list[str]
    duplicate_source_ids: list[str]
    duplicate_target_ids: list[str]
    mismatched_orders: list[dict[str, Any]]
    source_total_amount: str
    target_total_amount: str
    passed: bool

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def reconcile_orders_by_key(
    source_orders: list[dict[str, Any]],
    target_orders: list[dict[str, Any]],
    tolerance: Decimal = Decimal("0.01"),
) -> OrderReconciliationReport:
    """Reconcile source and target orders by order_id key, status, and total_amount.

    Prevents offsetting aggregate errors from hiding missing, duplicate, or
    incorrectly updated order records.
    """
    src_map: dict[str, dict[str, Any]] = {}
    dup_src: list[str] = []
    src_sum = Decimal("0.00")
    for row in source_orders:
        oid = str(row["order_id"])
        src_sum += Decimal(str(row["total_amount"]))
        if oid in src_map:
            dup_src.append(oid)
        src_map[oid] = row

    tgt_map: dict[str, dict[str, Any]] = {}
    dup_tgt: list[str] = []
    tgt_sum = Decimal("0.00")
    for row in target_orders:
        oid = str(row["order_id"])
        tgt_sum += Decimal(str(row["total_amount"]))
        if oid in tgt_map:
            dup_tgt.append(oid)
        tgt_map[oid] = row

    missing_ids = sorted(set(src_map) - set(tgt_map))
    extra_ids = sorted(set(tgt_map) - set(src_map))
    mismatched: list[dict[str, Any]] = []

    for oid in sorted(set(src_map) & set(tgt_map)):
        s_row = src_map[oid]
        t_row = tgt_map[oid]
        s_amt = Decimal(str(s_row["total_amount"]))
        t_amt = Decimal(str(t_row["total_amount"]))
        s_status = str(s_row.get("order_status", "")).lower()
        t_status = str(t_row.get("order_status", "")).lower()
        if abs(s_amt - t_amt) > tolerance or s_status != t_status:
            mismatched.append(
                {
                    "order_id": oid,
                    "source_amount": str(s_amt),
                    "target_amount": str(t_amt),
                    "source_status": s_status,
                    "target_status": t_status,
                }
            )

    passed = (
        not missing_ids
        and not extra_ids
        and not dup_src
        and not dup_tgt
        and not mismatched
        and abs(src_sum - tgt_sum) <= tolerance
    )

    return OrderReconciliationReport(
        source_count=len(source_orders),
        target_count=len(target_orders),
        missing_order_ids=missing_ids,
        extra_order_ids=extra_ids,
        duplicate_source_ids=sorted(set(dup_src)),
        duplicate_target_ids=sorted(set(dup_tgt)),
        mismatched_orders=mismatched,
        source_total_amount=str(src_sum),
        target_total_amount=str(tgt_sum),
        passed=passed,
    )
