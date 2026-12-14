"""DuckDB & Pandas data loader for the Enterprise Retail Lakehouse Streamlit dashboard."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

from monitoring.audit import load_audit_history


@dataclass(frozen=True)
class DashboardDataset:
    """Loaded processed tables and operational metadata for dashboard rendering."""

    source_name: str
    orders: pd.DataFrame
    customers: pd.DataFrame
    products: pd.DataFrame
    payments: pd.DataFrame
    gold_daily_orders: pd.DataFrame
    gold_revenue_summary: pd.DataFrame
    gold_clv: pd.DataFrame
    gold_product_sales: pd.DataFrame
    audit_runs: pd.DataFrame
    warnings: tuple[str, ...]


def _read_jsonl_or_csv(con: duckdb.DuckDBPyConnection, path: Path) -> pd.DataFrame:
    if not path.exists():
        return pd.DataFrame()
    posix = str(path.resolve()).replace("\\", "/")
    if path.suffix.lower() == ".csv":
        return con.execute(f"SELECT * FROM read_csv_auto('{posix}', header=true)").df()
    return con.execute(f"SELECT * FROM read_json_auto('{posix}')").df()


def load_dashboard_dataset(
    staging_dir: Path = Path("data/warehouse_staging"),
    sample_dir: Path = Path("data/sample"),
    audit_log_path: Path = Path("monitoring/audit_log.jsonl"),
) -> DashboardDataset:
    """Load processed Silver/Gold staging exports (with clean sample fallback and warnings)."""
    warnings: list[str] = []
    con = duckdb.connect(":memory:")

    if staging_dir.exists() and (staging_dir / "stg_orders.jsonl").exists():
        source_name = f"warehouse_staging ({staging_dir})"
        orders = _read_jsonl_or_csv(con, staging_dir / "stg_orders.jsonl")
        customers = _read_jsonl_or_csv(con, staging_dir / "stg_customers.jsonl")
        products = _read_jsonl_or_csv(con, staging_dir / "stg_products.jsonl")
        payments = _read_jsonl_or_csv(con, staging_dir / "stg_payments.jsonl")
        gold_daily = _read_jsonl_or_csv(con, staging_dir / "gold_daily_orders.jsonl")
        gold_rev = _read_jsonl_or_csv(con, staging_dir / "gold_revenue_summary.jsonl")
        gold_clv = _read_jsonl_or_csv(con, staging_dir / "gold_customer_lifetime_value.jsonl")
        gold_prod = _read_jsonl_or_csv(con, staging_dir / "gold_product_sales.jsonl")
    elif sample_dir.exists() and (sample_dir / "orders.csv").exists():
        source_name = f"sample_fallback ({sample_dir})"
        warnings.append(
            "Processed `data/warehouse_staging` files were not found; displaying deterministic sample data."
        )
        orders = _read_jsonl_or_csv(con, sample_dir / "orders.csv")
        customers = _read_jsonl_or_csv(con, sample_dir / "customers.csv")
        products = _read_jsonl_or_csv(con, sample_dir / "products.csv")
        payments = _read_jsonl_or_csv(con, sample_dir / "payments.jsonl")
        gold_daily = pd.DataFrame()
        gold_rev = pd.DataFrame()
        gold_clv = pd.DataFrame()
        gold_prod = pd.DataFrame()
    else:
        source_name = "unavailable"
        warnings.append(
            f"No dataset found in {staging_dir} or {sample_dir}. Run the lakehouse pipeline first."
        )
        empty = pd.DataFrame()
        return DashboardDataset(
            source_name=source_name,
            orders=empty,
            customers=empty,
            products=empty,
            payments=empty,
            gold_daily_orders=empty,
            gold_revenue_summary=empty,
            gold_clv=empty,
            gold_product_sales=empty,
            audit_runs=empty,
            warnings=tuple(warnings),
        )

    if not orders.empty:
        if "order_date" not in orders.columns and "order_timestamp" in orders.columns:
            orders["order_date"] = pd.to_datetime(orders["order_timestamp"]).dt.date
        else:
            orders["order_date"] = pd.to_datetime(orders["order_date"]).dt.date
        for numeric_col in ("subtotal_amount", "discount_amount", "tax_amount", "total_amount"):
            if numeric_col in orders.columns:
                orders[numeric_col] = pd.to_numeric(orders[numeric_col], errors="coerce").fillna(0.0)

    if not payments.empty and "amount" in payments.columns:
        payments["amount"] = pd.to_numeric(payments["amount"], errors="coerce").fillna(0.0)

    if not gold_prod.empty:
        for col in ("net_item_revenue", "estimated_gross_profit", "total_units_sold"):
            if col in gold_prod.columns:
                gold_prod[col] = pd.to_numeric(gold_prod[col], errors="coerce").fillna(0.0)

    if not gold_clv.empty and "lifetime_net_spend" in gold_clv.columns:
        gold_clv["lifetime_net_spend"] = pd.to_numeric(
            gold_clv["lifetime_net_spend"], errors="coerce"
        ).fillna(0.0)

    audit_records = load_audit_history(audit_log_path)
    audit_df = pd.DataFrame(audit_records) if audit_records else pd.DataFrame()

    return DashboardDataset(
        source_name=source_name,
        orders=orders,
        customers=customers,
        products=products,
        payments=payments,
        gold_daily_orders=gold_daily,
        gold_revenue_summary=gold_rev,
        gold_clv=gold_clv,
        gold_product_sales=gold_prod,
        audit_runs=audit_df,
        warnings=tuple(warnings),
    )


def filter_orders(
    orders: pd.DataFrame,
    start_date: date | None = None,
    end_date: date | None = None,
    countries: list[str] | None = None,
    channels: list[str] | None = None,
    statuses: list[str] | None = None,
) -> pd.DataFrame:
    """Apply interactive slicer filters to orders DataFrame."""
    if orders.empty:
        return orders.copy()
    mask = pd.Series(True, index=orders.index)
    if start_date is not None:
        mask &= orders["order_date"] >= start_date
    if end_date is not None:
        mask &= orders["order_date"] <= end_date
    if countries:
        mask &= orders["shipping_country"].isin(countries)
    if channels:
        mask &= orders["order_channel"].isin(channels)
    if statuses:
        mask &= orders["order_status"].isin(statuses)
    return orders.loc[mask].copy()


def compute_executive_kpis(
    filtered_orders: pd.DataFrame,
    payments: pd.DataFrame,
) -> dict[str, Any]:
    """Compute Power BI aligned executive KPI metrics from filtered orders & payments."""
    if filtered_orders.empty:
        return {
            "total_orders": 0,
            "active_orders": 0,
            "cancelled_orders": 0,
            "gross_order_value": 0.0,
            "net_recognized_revenue": 0.0,
            "avg_order_value": 0.0,
            "cancellation_rate_pct": 0.0,
            "captured_payments": 0.0,
            "refunded_amount": 0.0,
            "unique_customers": 0,
        }

    total_orders = int(len(filtered_orders))
    active_mask = filtered_orders["order_status"] != "cancelled"
    active_orders = int(active_mask.sum())
    cancelled_orders = total_orders - active_orders
    gross_value = float(filtered_orders["total_amount"].sum())
    net_revenue = float(filtered_orders.loc[active_mask, "total_amount"].sum())
    aov = net_revenue / active_orders if active_orders > 0 else 0.0
    cancel_pct = (cancelled_orders / total_orders) * 100.0 if total_orders > 0 else 0.0

    captured = 0.0
    refunded = 0.0
    if not payments.empty:
        order_ids = set(filtered_orders["order_id"].tolist())
        rel_pay = payments[payments["order_id"].isin(order_ids)]
        captured = float(rel_pay.loc[rel_pay["payment_status"] == "captured", "amount"].sum())
        refunded = float(rel_pay.loc[rel_pay["payment_status"] == "refunded", "amount"].sum())

    return {
        "total_orders": total_orders,
        "active_orders": active_orders,
        "cancelled_orders": cancelled_orders,
        "gross_order_value": round(gross_value, 2),
        "net_recognized_revenue": round(net_revenue, 2),
        "avg_order_value": round(aov, 2),
        "cancellation_rate_pct": round(cancel_pct, 2),
        "captured_payments": round(captured, 2),
        "refunded_amount": round(refunded, 2),
        "unique_customers": int(filtered_orders["customer_id"].nunique()),
    }
