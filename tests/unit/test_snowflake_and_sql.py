"""Unit tests validating Snowflake DDL artifacts and executing all 52 analytical SQL queries on deterministic DuckDB fixtures."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from snowflake.deploy_snowflake import DDL_EXECUTION_ORDER, deploy_snowflake


@pytest.mark.unit
def test_snowflake_ddl_bundle_and_dry_run_deploy() -> None:
    sf_dir = Path("snowflake")
    summary = deploy_snowflake(sf_dir, dry_run=True)
    assert list(summary.keys()) == DDL_EXECUTION_ORDER
    assert all(count >= 2 for count in summary.values())

    combined = "\n".join((sf_dir / f).read_text(encoding="utf-8") for f in DDL_EXECUTION_ORDER)
    for required_construct in (
        "AUTO_SUSPEND",
        "RESOURCE MONITOR",
        "COPY INTO",
        "CREATE OR REPLACE MASKING POLICY",
        "CREATE OR REPLACE ROW ACCESS POLICY",
        "SECURE VIEW",
        "CREATE OR REPLACE PIPE",
        "CREATE OR REPLACE STREAM",
        "CREATE OR REPLACE TASK",
        "DYNAMIC TABLE",
        "CLONE",
        "QUERY_HISTORY",
    ):
        assert required_construct in combined


def _seed_deterministic_duckdb(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE SCHEMA analytics_dw;")
    con.execute("CREATE SCHEMA analytics_dw_marts;")

    con.execute(
        """
        CREATE TABLE analytics_dw.gold_daily_orders (
            order_date DATE, order_channel VARCHAR, order_status VARCHAR,
            order_count BIGINT, unique_customers BIGINT, gross_subtotal NUMERIC(14,2),
            total_discounts NUMERIC(14,2), total_tax NUMERIC(14,2),
            total_revenue NUMERIC(14,2), avg_order_value NUMERIC(12,2)
        );
        INSERT INTO analytics_dw.gold_daily_orders VALUES
            ('2026-05-01', 'web', 'completed', 2, 2, 300.00, 10.00, 14.50, 304.50, 152.25),
            ('2026-06-15', 'mobile_ios', 'completed', 1, 1, 200.00, 0.00, 10.00, 210.00, 210.00),
            ('2026-06-20', 'web', 'cancelled', 1, 1, 100.00, 0.00, 5.00, 105.00, 105.00);
        """
    )

    con.execute(
        """
        CREATE TABLE analytics_dw_marts.dim_date (
            date_key INTEGER, date_day DATE, year INTEGER, quarter INTEGER,
            month INTEGER, year_month VARCHAR, month_name VARCHAR,
            day_of_week INTEGER, day_name VARCHAR, is_weekend BOOLEAN
        );
        INSERT INTO analytics_dw_marts.dim_date VALUES
            (20260501, '2026-05-01', 2026, 2, 5, '2026-05', 'May', 5, 'Friday', FALSE),
            (20260615, '2026-06-15', 2026, 2, 6, '2026-06', 'June', 1, 'Monday', FALSE),
            (20260620, '2026-06-20', 2026, 2, 6, '2026-06', 'June', 6, 'Saturday', TRUE);

        CREATE TABLE analytics_dw_marts.dim_customers (
            customer_id VARCHAR, email VARCHAR, email_sha256 VARCHAR, email_masked VARCHAR,
            first_name VARCHAR, last_name VARCHAR, full_name VARCHAR, country VARCHAR, city VARCHAR,
            customer_segment VARCHAR, loyalty_tier VARCHAR, signup_date DATE, is_active BOOLEAN,
            is_deleted BOOLEAN, total_orders INTEGER, completed_orders INTEGER,
            lifetime_net_spend NUMERIC(14,2), first_order_at TIMESTAMPTZ, last_order_at TIMESTAMPTZ,
            customer_tier VARCHAR, created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ
        );
        INSERT INTO analytics_dw_marts.dim_customers VALUES
            ('cust-1', 'alice@example.com', 'h1', 'a***@example.com', 'Alice', 'Smith', 'Alice Smith', 'QA', 'Doha', 'vip', 'platinum', '2026-04-01', TRUE, FALSE, 2, 2, 310.00, '2026-05-01T10:00:00Z', '2026-06-15T12:00:00Z', 'silver', '2026-04-01T00:00:00Z', '2026-06-15T12:00:00Z'),
            ('cust-2', 'bob@example.com', 'h2', 'b***@example.com', 'Bob', 'Jones', 'Bob Jones', 'US', 'Austin', 'returning', 'gold', '2026-05-01', TRUE, FALSE, 2, 1, 204.50, '2026-05-01T11:00:00Z', '2026-06-20T14:00:00Z', 'bronze', '2026-05-01T00:00:00Z', '2026-06-20T14:00:00Z'),
            ('cust-3', 'cara@example.com', 'h3', 'c***@example.com', 'Cara', 'Lee', 'Cara Lee', 'DE', 'Berlin', 'consumer', 'standard', '2026-05-10', TRUE, FALSE, 0, 0, 0.00, NULL, NULL, 'bronze', '2026-05-10T00:00:00Z', '2026-05-10T00:00:00Z');

        CREATE TABLE analytics_dw_marts.dim_customers_scd2 (
            customer_version_sk VARCHAR, customer_id VARCHAR, email VARCHAR,
            first_name VARCHAR, last_name VARCHAR, full_name VARCHAR, country VARCHAR, city VARCHAR,
            customer_segment VARCHAR, loyalty_tier VARCHAR, signup_date DATE, is_active BOOLEAN,
            is_deleted BOOLEAN, valid_from TIMESTAMPTZ, valid_to TIMESTAMPTZ, is_current BOOLEAN
        );
        INSERT INTO analytics_dw_marts.dim_customers_scd2 VALUES
            ('sk-1', 'cust-1', 'alice@example.com', 'Alice', 'Smith', 'Alice Smith', 'QA', 'Doha', 'consumer', 'silver', '2026-04-01', TRUE, FALSE, '2026-04-01T00:00:00Z', '2026-06-01T00:00:00Z', FALSE),
            ('sk-2', 'cust-1', 'alice@example.com', 'Alice', 'Smith', 'Alice Smith', 'QA', 'Doha', 'vip', 'platinum', '2026-04-01', TRUE, FALSE, '2026-06-01T00:00:00Z', NULL, TRUE),
            ('sk-3', 'cust-2', 'bob@example.com', 'Bob', 'Jones', 'Bob Jones', 'US', 'Austin', 'returning', 'gold', '2026-05-01', TRUE, FALSE, '2026-05-01T00:00:00Z', NULL, TRUE);

        CREATE TABLE analytics_dw_marts.dim_suppliers (
            supplier_id VARCHAR, supplier_code VARCHAR, supplier_name VARCHAR,
            country VARCHAR, lead_time_days INTEGER, reliability_score NUMERIC(5,4),
            supplier_tier VARCHAR, is_active BOOLEAN, updated_at TIMESTAMPTZ
        );
        INSERT INTO analytics_dw_marts.dim_suppliers VALUES
            ('sup-1', 'SUP01', 'Apex Supply', 'DE', 5, 0.9700, 'preferred', TRUE, '2026-05-01T00:00:00Z');

        CREATE TABLE analytics_dw_marts.dim_products (
            product_id VARCHAR, sku VARCHAR, product_name VARCHAR, category VARCHAR,
            subcategory VARCHAR, brand VARCHAR, supplier_id VARCHAR, unit_price NUMERIC(12,2),
            cost_price NUMERIC(12,2), unit_margin NUMERIC(12,2), margin_pct NUMERIC(6,2),
            currency VARCHAR, is_active BOOLEAN, order_line_count INTEGER,
            total_units_sold INTEGER, net_sales_amount NUMERIC(14,2),
            created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ
        );
        INSERT INTO analytics_dw_marts.dim_products VALUES
            ('prod-1', 'SKU-001', 'Pro Headphones', 'Electronics', 'Audio', 'Sonic', 'sup-1', 100.00, 45.00, 55.00, 55.00, 'USD', TRUE, 2, 3, 290.00, '2026-01-01T00:00:00Z', '2026-05-01T00:00:00Z'),
            ('prod-2', 'SKU-002', 'Smart Hub', 'Electronics', 'Home', 'Domus', 'sup-1', 200.00, 90.00, 110.00, 55.00, 'USD', TRUE, 1, 1, 200.00, '2026-01-01T00:00:00Z', '2026-05-01T00:00:00Z');

        CREATE TABLE analytics_dw_marts.dim_stores (
            store_id VARCHAR, store_code VARCHAR, store_name VARCHAR, store_type VARCHAR,
            country VARCHAR, city VARCHAR, region VARCHAR, opened_date DATE, is_active BOOLEAN, updated_at TIMESTAMPTZ
        );
        INSERT INTO analytics_dw_marts.dim_stores VALUES
            ('store-1', 'STR01', 'Doha Flagship', 'physical', 'QA', 'Doha', 'MENA', '2024-01-01', TRUE, '2026-05-01T00:00:00Z'),
            ('STORE-UNKNOWN', 'UNK-000', 'Digital / Unassigned Fulfillment', 'online', 'US', 'Virtual', 'NA', '2020-01-01', TRUE, '2020-01-01T00:00:00Z');

        CREATE TABLE analytics_dw_marts.dim_locations (
            location_key VARCHAR, country_code VARCHAR, country_name VARCHAR, city VARCHAR,
            region VARCHAR, standard_tax_rate NUMERIC(6,4)
        );
        INSERT INTO analytics_dw_marts.dim_locations VALUES
            ('loc-1', 'QA', 'Qatar', 'Doha', 'MENA', 0.0000),
            ('loc-2', 'US', 'United States', 'Austin', 'NA', 0.0825);

        CREATE TABLE analytics_dw_marts.dim_employees (
            employee_id VARCHAR, store_id VARCHAR, store_code VARCHAR, store_name VARCHAR,
            store_country VARCHAR, store_region VARCHAR, first_name VARCHAR, last_name VARCHAR,
            full_name VARCHAR, role VARCHAR, hire_date DATE, is_active BOOLEAN, updated_at TIMESTAMPTZ
        );
        INSERT INTO analytics_dw_marts.dim_employees VALUES
            ('emp-1', 'store-1', 'STR01', 'Doha Flagship', 'QA', 'MENA', 'Tariq', 'Ali', 'Tariq Ali', 'manager', '2024-02-01', TRUE, '2026-05-01T00:00:00Z');

        CREATE TABLE analytics_dw_marts.dim_payment_methods (
            payment_method_key VARCHAR, payment_method VARCHAR, payment_group VARCHAR, standard_fee_bps INTEGER
        );
        INSERT INTO analytics_dw_marts.dim_payment_methods VALUES
            ('pm-card', 'card', 'credit_debit', 240),
            ('pm-apple', 'apple_pay', 'digital_wallet', 220);

        CREATE TABLE analytics_dw_marts.fact_orders (
            order_id VARCHAR, customer_id VARCHAR, store_id VARCHAR, campaign_id VARCHAR,
            order_date_key INTEGER, order_date DATE, order_status VARCHAR, order_channel VARCHAR,
            currency VARCHAR, fx_rate_to_usd NUMERIC(10,4), shipping_country VARCHAR,
            item_count INTEGER, total_units INTEGER, subtotal_amount NUMERIC(12,2),
            discount_amount NUMERIC(12,2), tax_amount NUMERIC(12,2), total_amount NUMERIC(12,2),
            total_amount_usd NUMERIC(12,2), captured_payment_amount NUMERIC(12,2),
            refunded_payment_amount NUMERIC(12,2), failed_payment_attempts INTEGER, refund_count INTEGER,
            net_recognized_revenue NUMERIC(12,2), order_timestamp TIMESTAMPTZ, updated_at TIMESTAMPTZ
        );
        INSERT INTO analytics_dw_marts.fact_orders VALUES
            ('ord-1', 'cust-1', 'store-1', 'camp-1', 20260501, '2026-05-01', 'completed', 'web', 'USD', 1.0000, 'QA', 1, 1, 100.00, 0.00, 0.00, 100.00, 100.00, 100.00, 0.00, 0, 0, 100.00, '2026-05-01T10:00:00Z', '2026-05-01T10:05:00Z'),
            ('ord-2', 'cust-2', 'STORE-UNKNOWN', 'camp-1', 20260501, '2026-05-01', 'completed', 'web', 'USD', 1.0000, 'US', 1, 2, 200.00, 10.00, 14.50, 204.50, 204.50, 204.50, 25.00, 0, 1, 204.50, '2026-05-01T11:00:00Z', '2026-05-01T11:05:00Z'),
            ('ord-3', 'cust-1', 'store-1', NULL, 20260615, '2026-06-15', 'completed', 'mobile_ios', 'USD', 1.0000, 'QA', 2, 2, 200.00, 0.00, 10.00, 210.00, 210.00, 210.00, 0.00, 0, 0, 210.00, '2026-06-15T12:00:00Z', '2026-06-15T12:05:00Z'),
            ('ord-4', 'cust-2', 'STORE-UNKNOWN', NULL, 20260620, '2026-06-20', 'cancelled', 'web', 'USD', 1.0000, 'US', 1, 1, 100.00, 0.00, 5.00, 105.00, 105.00, 105.00, 105.00, 1, 1, 0.00, '2026-06-20T14:00:00Z', '2026-06-20T14:30:00Z');

        CREATE TABLE analytics_dw_marts.fact_order_items (
            order_item_id VARCHAR, order_id VARCHAR, customer_id VARCHAR, product_id VARCHAR,
            order_date_key INTEGER, order_date DATE, order_status VARCHAR, shipping_country VARCHAR,
            quantity INTEGER, unit_price NUMERIC(12,2), cost_price NUMERIC(12,2),
            discount_amount NUMERIC(12,2), line_total NUMERIC(12,2), estimated_gross_profit NUMERIC(12,2),
            created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ
        );
        INSERT INTO analytics_dw_marts.fact_order_items VALUES
            ('oi-1', 'ord-1', 'cust-1', 'prod-1', 20260501, '2026-05-01', 'completed', 'QA', 1, 100.00, 45.00, 0.00, 100.00, 55.00, '2026-05-01T10:00:00Z', '2026-05-01T10:05:00Z'),
            ('oi-2', 'ord-2', 'cust-2', 'prod-1', 20260501, '2026-05-01', 'completed', 'US', 2, 100.00, 45.00, 10.00, 190.00, 100.00, '2026-05-01T11:00:00Z', '2026-05-01T11:05:00Z'),
            ('oi-3', 'ord-3', 'cust-1', 'prod-1', 20260615, '2026-06-15', 'completed', 'QA', 1, 100.00, 45.00, 0.00, 100.00, 55.00, '2026-06-15T12:00:00Z', '2026-06-15T12:05:00Z'),
            ('oi-4', 'ord-3', 'cust-1', 'prod-2', 20260615, '2026-06-15', 'completed', 'QA', 1, 100.00, 45.00, 0.00, 100.00, 55.00, '2026-06-15T12:00:00Z', '2026-06-15T12:05:00Z'),
            ('oi-5', 'ord-4', 'cust-2', 'prod-2', 20260620, '2026-06-20', 'cancelled', 'US', 1, 100.00, 45.00, 0.00, 100.00, 55.00, '2026-06-20T14:00:00Z', '2026-06-20T14:30:00Z');

        CREATE TABLE analytics_dw_marts.fact_payments (
            payment_id VARCHAR, order_id VARCHAR, customer_id VARCHAR, payment_method_key VARCHAR,
            payment_method VARCHAR, payment_status VARCHAR, currency VARCHAR, amount NUMERIC(12,2),
            estimated_fee_amount NUMERIC(12,2), transaction_ref VARCHAR, payment_date_key INTEGER,
            paid_at TIMESTAMPTZ, updated_at TIMESTAMPTZ
        );
        INSERT INTO analytics_dw_marts.fact_payments VALUES
            ('pay-1', 'ord-1', 'cust-1', 'pm-card', 'card', 'captured', 'USD', 100.00, 2.40, 'tx-1', 20260501, '2026-05-01T10:02:00Z', '2026-05-01T10:05:00Z'),
            ('pay-2', 'ord-2', 'cust-2', 'pm-apple', 'apple_pay', 'captured', 'USD', 204.50, 4.50, 'tx-2', 20260501, '2026-05-01T11:03:00Z', '2026-05-01T11:05:00Z'),
            ('pay-3', 'ord-3', 'cust-1', 'pm-card', 'card', 'captured', 'USD', 210.00, 5.04, 'tx-3', 20260615, '2026-06-15T12:02:00Z', '2026-06-15T12:05:00Z'),
            ('pay-4', 'ord-4', 'cust-2', 'pm-card', 'card', 'failed', 'USD', 105.00, 2.52, 'tx-4', 20260620, NULL, '2026-06-20T14:05:00Z');

        CREATE TABLE analytics_dw_marts.fact_returns (
            return_id VARCHAR, order_id VARCHAR, order_item_id VARCHAR, product_id VARCHAR,
            customer_id VARCHAR, return_date_key INTEGER, return_date DATE, return_reason VARCHAR,
            return_status VARCHAR, quantity_returned INTEGER, completed_refund_amount NUMERIC(12,2),
            latest_refund_reason VARCHAR, returned_at TIMESTAMPTZ, updated_at TIMESTAMPTZ
        );
        INSERT INTO analytics_dw_marts.fact_returns VALUES
            ('ret-1', 'ord-2', 'oi-2', 'prod-1', 'cust-2', 20260505, '2026-05-05', 'damaged', 'approved', 1, 25.00, 'damaged', '2026-05-05T09:00:00Z', '2026-05-05T09:30:00Z');

        CREATE TABLE analytics_dw_marts.fact_inventory_snapshots (
            inventory_id VARCHAR, snapshot_date_key INTEGER, snapshot_date DATE,
            product_id VARCHAR, store_id VARCHAR, supplier_id VARCHAR, category VARCHAR,
            store_country VARCHAR, store_region VARCHAR, quantity_on_hand INTEGER,
            reorder_level INTEGER, unit_cost NUMERIC(12,2), stock_valuation_amount NUMERIC(14,2),
            is_below_reorder_level BOOLEAN, is_stockout BOOLEAN, updated_at TIMESTAMPTZ
        );
        INSERT INTO analytics_dw_marts.fact_inventory_snapshots VALUES
            ('inv-1', 20260620, '2026-06-20', 'prod-1', 'store-1', 'sup-1', 'Electronics', 'QA', 'MENA', 4, 5, 45.00, 180.00, TRUE, FALSE, '2026-06-20T00:00:00Z'),
            ('inv-2', 20260620, '2026-06-20', 'prod-2', 'store-1', 'sup-1', 'Electronics', 'QA', 'MENA', 20, 5, 90.00, 1800.00, FALSE, FALSE, '2026-06-20T00:00:00Z');

        CREATE TABLE analytics_dw_marts.fact_customer_activity (
            event_id VARCHAR, customer_id VARCHAR, session_id VARCHAR, product_id VARCHAR,
            event_date_key INTEGER, event_date DATE, event_type VARCHAR, device_type VARCHAR,
            page_url VARCHAR, is_authenticated_user BOOLEAN, event_timestamp TIMESTAMPTZ
        );
        INSERT INTO analytics_dw_marts.fact_customer_activity VALUES
            ('ev-1', 'cust-1', 'sess-1', 'prod-1', 20260501, '2026-05-01', 'view_item', 'desktop', '/p/1', TRUE, '2026-05-01T09:50:00Z'),
            ('ev-2', 'cust-1', 'sess-1', 'prod-1', 20260501, '2026-05-01', 'add_to_cart', 'desktop', '/cart', TRUE, '2026-05-01T09:55:00Z'),
            ('ev-3', 'cust-1', 'sess-1', 'prod-1', 20260501, '2026-05-01', 'purchase', 'desktop', '/checkout', TRUE, '2026-05-01T10:00:00Z'),
            ('ev-4', 'cust-3', 'sess-2', 'prod-2', 20260512, '2026-05-12', 'add_to_cart', 'mobile', '/cart', TRUE, '2026-05-12T10:00:00Z');

        CREATE TABLE analytics_dw_marts.fact_shipping (
            shipment_id VARCHAR, order_id VARCHAR, customer_id VARCHAR, shipping_country VARCHAR,
            carrier VARCHAR, service_level VARCHAR, shipment_status VARCHAR, shipping_cost NUMERIC(12,2),
            shipped_at TIMESTAMPTZ, delivered_at TIMESTAMPTZ, transit_hours NUMERIC(8,2),
            is_delivered BOOLEAN, updated_at TIMESTAMPTZ
        );
        INSERT INTO analytics_dw_marts.fact_shipping VALUES
            ('shp-1', 'ord-1', 'cust-1', 'QA', 'DHL', 'express', 'delivered', 12.00, '2026-05-01T12:00:00Z', '2026-05-02T12:00:00Z', 24.00, TRUE, '2026-05-02T12:00:00Z'),
            ('shp-2', 'ord-2', 'cust-2', 'US', 'UPS', 'standard', 'delivered', 8.00, '2026-05-01T15:00:00Z', '2026-05-03T15:00:00Z', 48.00, TRUE, '2026-05-03T15:00:00Z');

        CREATE TABLE analytics_dw_marts.fact_marketing_attribution (
            campaign_id VARCHAR, campaign_name VARCHAR, channel VARCHAR, currency VARCHAR,
            start_date DATE, end_date DATE, budget_amount NUMERIC(12,2), spend_amount NUMERIC(12,2),
            attributed_orders INTEGER, completed_attributed_orders INTEGER,
            attributed_revenue NUMERIC(14,2), roas NUMERIC(10,2), updated_at TIMESTAMPTZ
        );
        INSERT INTO analytics_dw_marts.fact_marketing_attribution VALUES
            ('camp-1', 'Spring Launch', 'paid_search', 'USD', '2026-04-15', '2026-05-31', 500.00, 100.00, 2, 2, 304.50, 3.05, '2026-06-01T00:00:00Z');
        """
    )


@pytest.mark.unit
def test_all_52_analytical_sql_queries_execute_cleanly_on_deterministic_fixtures() -> None:
    queries = sorted(Path("sql/analytics").glob("*.sql"))
    assert len(queries) >= 52, f"Expected >= 52 analytical SQL queries, found {len(queries)}"

    con = duckdb.connect(":memory:")
    _seed_deterministic_duckdb(con)

    results_by_name: dict[str, list[tuple]] = {}
    for sql_file in queries:
        sql_text = sql_file.read_text(encoding="utf-8")
        try:
            rows = con.execute(sql_text).fetchall()
        except Exception as exc:  # pragma: no cover - surfaced explicitly on failure
            pytest.fail(f"SQL query failed on deterministic DuckDB fixture ({sql_file.name}): {exc}")
        results_by_name[sql_file.name] = rows

    # Spot-check exact deterministic outputs across core business queries
    flash_rows = results_by_name["52_daily_flash_executive_kpi_snapshot.sql"]
    assert len(flash_rows) == 1
    assert flash_rows[0][0] == 4  # total_orders
    assert flash_rows[0][1] == 3  # active_orders
    assert float(flash_rows[0][5]) == pytest.approx(514.50, abs=0.01)  # net_recognized_revenue

    parity_rows = results_by_name["36_gold_vs_marts_revenue_parity_check.sql"]
    assert parity_rows[0][5] is True  # gold_gross_revenue == mart_gross_revenue (619.50)

    stockout_rows = results_by_name["22_inventory_stockout_risk_report.sql"]
    assert len(stockout_rows) == 1
    assert stockout_rows[0][3] == "SKU-001"  # qty 4 <= reorder 5

    roas_rows = results_by_name["39_campaign_roas_and_budget_utilization.sql"]
    assert len(roas_rows) == 1
    assert float(roas_rows[0][9]) == pytest.approx(3.05, abs=0.01)

    late_dim_rows = results_by_name["47_late_dimension_unassigned_store_audit.sql"]
    assert any(row[0] == "STORE-UNKNOWN" and row[4] == 2 for row in late_dim_rows)
