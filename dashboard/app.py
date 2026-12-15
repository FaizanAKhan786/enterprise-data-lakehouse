"""Enterprise Retail Data Lakehouse — Interactive Analytics Dashboard."""

from __future__ import annotations

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import streamlit as st

from dashboard.data_loader import (
    compute_executive_kpis,
    filter_orders,
    load_dashboard_dataset,
)

st.set_page_config(
    page_title="Enterprise Retail Lakehouse Analytics",
    page_icon=":bar_chart:",
    layout="wide",
)

st.title("Enterprise Retail Data Lakehouse — Executive Analytics")
st.caption(
    "Azure ADLS Gen2 / Databricks Delta Lake -> PostgreSQL & Snowflake Marts -> Power BI / Streamlit"
)

dataset = load_dashboard_dataset()

for msg in dataset.warnings:
    st.warning(msg)

if dataset.orders.empty:
    st.error(
        "No processed orders are available to display. "
        "Run `python -m scripts.generate_dataset` and `python -m scripts.orchestrate_e2e` first."
    )
    st.stop()

st.sidebar.header("Lakehouse Slicers")
st.sidebar.caption(f"Source: `{dataset.source_name}`")

min_date = dataset.orders["order_date"].min()
max_date = dataset.orders["order_date"].max()
date_range = st.sidebar.date_input(
    "Order Date Range",
    value=(min_date, max_date),
    min_value=min_date,
    max_value=max_date,
)
start_date, end_date = (
    (date_range[0], date_range[1]) if isinstance(date_range, tuple) and len(date_range) == 2 else (min_date, max_date)
)

all_countries = sorted(dataset.orders["shipping_country"].dropna().unique().tolist())
selected_countries = st.sidebar.multiselect("Shipping Country", all_countries, default=all_countries)

all_channels = sorted(dataset.orders["order_channel"].dropna().unique().tolist())
selected_channels = st.sidebar.multiselect("Order Channel", all_channels, default=all_channels)

all_statuses = sorted(dataset.orders["order_status"].dropna().unique().tolist())
selected_statuses = st.sidebar.multiselect("Order Status", all_statuses, default=all_statuses)

filtered = filter_orders(
    dataset.orders,
    start_date=start_date,
    end_date=end_date,
    countries=selected_countries,
    channels=selected_channels,
    statuses=selected_statuses,
)

if filtered.empty:
    st.info("No orders match the active slicer combination. Broaden your filter selection.")
    st.stop()

kpis = compute_executive_kpis(filtered, dataset.payments)

st.sidebar.download_button(
    label="Export Filtered Orders (CSV)",
    data=filtered.to_csv(index=False).encode("utf-8"),
    file_name="lakehouse_filtered_orders.csv",
    mime="text/csv",
)

tabs = st.tabs(
    [
        "1. Executive KPIs",
        "2. Revenue & Channels",
        "3. Customer Cohorts & CLV",
        "4. Profitability & Products",
        "5. Regional Performance",
        "6. Pipeline Quality & Audit",
    ]
)

with tabs[0]:
    r1_c1, r1_c2, r1_c3 = st.columns(3)
    r1_c1.metric("Net Recognized Revenue", f"${kpis['net_recognized_revenue']:,.2f}")
    r1_c2.metric("Gross Order Value", f"${kpis['gross_order_value']:,.2f}")
    r1_c3.metric("Captured Payments", f"${kpis['captured_payments']:,.2f}")

    r2_c1, r2_c2, r2_c3 = st.columns(3)
    r2_c1.metric("Active Orders", f"{kpis['active_orders']:,}")
    r2_c2.metric("Average Order Value", f"${kpis['avg_order_value']:,.2f}")
    r2_c3.metric("Cancellation Rate", f"{kpis['cancellation_rate_pct']:.2f}%")

    daily = (
        filtered.assign(
            recognized=filtered.apply(
                lambda r: r["total_amount"] if r["order_status"] != "cancelled" else 0.0, axis=1
            )
        )
        .groupby("order_date", as_index=False)["recognized"]
        .sum()
        .sort_values("order_date")
    )
    daily["rolling_7d_avg"] = daily["recognized"].rolling(7, min_periods=1).mean()
    st.subheader("Daily Net Recognized Revenue & 7-Day Rolling Average")
    fig, ax = plt.subplots(figsize=(11, 3.6))
    ax.plot(daily["order_date"], daily["recognized"], label="Daily Net Revenue", color="#93c5fd", linewidth=1.2)
    ax.plot(daily["order_date"], daily["rolling_7d_avg"], label="7-Day Moving Avg", color="#1d4ed8", linewidth=2.2)
    ax.set_ylabel("USD ($)")
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    ax.legend()
    plt.tight_layout()
    st.pyplot(fig)
    plt.close(fig)

with tabs[1]:
    st.subheader("Revenue & Order Volume by Channel and Status")
    col_l, col_r = st.columns(2)
    channel_rev = (
        filtered[filtered["order_status"] != "cancelled"]
        .groupby("order_channel", as_index=False)["total_amount"]
        .sum()
        .sort_values("total_amount", ascending=False)
    )
    fig_ch, ax_ch = plt.subplots(figsize=(6, 3.4))
    ax_ch.bar(channel_rev["order_channel"], channel_rev["total_amount"], color="#2563eb")
    ax_ch.set_title("Net Revenue by Channel")
    ax_ch.set_ylabel("USD ($)")
    plt.tight_layout()
    col_l.pyplot(fig_ch)
    plt.close(fig_ch)

    status_counts = filtered.groupby("order_status", as_index=False)["order_id"].count()
    fig_st, ax_st = plt.subplots(figsize=(6, 3.4))
    ax_st.bar(status_counts["order_status"], status_counts["order_id"], color="#0ea5e9")
    ax_st.set_title("Orders by Status")
    ax_st.set_ylabel("Order Count")
    plt.tight_layout()
    col_r.pyplot(fig_st)
    plt.close(fig_st)

    st.subheader("Order Drill-Down (Latest 100 Orders)")
    st.dataframe(
        filtered.sort_values("order_date", ascending=False).head(100),
        use_container_width=True,
    )

with tabs[2]:
    st.subheader("Customer Lifetime Value & Segmentation")
    if not dataset.gold_clv.empty:
        tier_df = (
            dataset.gold_clv.groupby("customer_tier", as_index=False)["lifetime_net_spend"]
            .agg(["count", "sum", "mean"])
            .reset_index()
        )
        fig_clv, ax_clv = plt.subplots(figsize=(9, 3.2))
        ax_clv.bar(tier_df["customer_tier"], tier_df["sum"], color="#10b981")
        ax_clv.set_title("Lifetime Net Spend by Customer Tier")
        ax_clv.set_ylabel("USD ($)")
        plt.tight_layout()
        st.pyplot(fig_clv)
        plt.close(fig_clv)
        st.dataframe(tier_df, use_container_width=True)
        st.subheader("Top 25 Customers (PII Masked)")
        top_cust = dataset.gold_clv.sort_values("lifetime_net_spend", ascending=False).head(25).copy()
        if "email" in top_cust.columns:
            top_cust["email_masked"] = top_cust["email"].astype(str).str.replace(
                r"(^[^@]{1,2})[^@]*(@.*$)", r"\1***\2", regex=True
            )
            top_cust = top_cust.drop(columns=["email"])
        st.dataframe(top_cust, use_container_width=True)
    else:
        st.info("Gold CLV snapshot not yet populated; showing active customer count from orders.")
        st.metric("Unique Ordering Customers", f"{kpis['unique_customers']:,}")

with tabs[3]:
    st.subheader("Category & Product Margin Performance")
    if not dataset.gold_product_sales.empty:
        cat_perf = (
            dataset.gold_product_sales.groupby("category", as_index=False)[
                ["net_item_revenue", "estimated_gross_profit", "total_units_sold"]
            ]
            .sum()
            .sort_values("net_item_revenue", ascending=False)
        )
        fig_cat, ax_cat = plt.subplots(figsize=(9, 3.2))
        ax_cat.bar(cat_perf["category"], cat_perf["net_item_revenue"], label="Net Sales", color="#3b82f6")
        ax_cat.bar(cat_perf["category"], cat_perf["estimated_gross_profit"], label="Gross Profit", color="#10b981")
        ax_cat.set_title("Category Revenue vs Gross Profit")
        ax_cat.set_ylabel("USD ($)")
        ax_cat.legend()
        plt.tight_layout()
        st.pyplot(fig_cat)
        plt.close(fig_cat)
        st.dataframe(cat_perf, use_container_width=True)
        st.subheader("SKU Drill-Down Table")
        st.dataframe(
            dataset.gold_product_sales.sort_values("net_item_revenue", ascending=False).head(50),
            use_container_width=True,
        )
    else:
        st.info("Gold product sales table not loaded yet.")

with tabs[4]:
    st.subheader("Regional Shipping Country Revenue & Payment Settlement")
    country_df = (
        filtered.groupby("shipping_country", as_index=False)
        .agg(order_count=("order_id", "count"), gross_value=("total_amount", "sum"))
        .sort_values("gross_value", ascending=False)
    )
    fig_cty, ax_cty = plt.subplots(figsize=(9, 3.2))
    ax_cty.bar(country_df["shipping_country"], country_df["gross_value"], color="#6366f1")
    ax_cty.set_title("Gross Order Value by Shipping Country")
    ax_cty.set_ylabel("USD ($)")
    plt.tight_layout()
    st.pyplot(fig_cty)
    plt.close(fig_cty)
    st.dataframe(country_df, use_container_width=True)

with tabs[5]:
    st.subheader("Pipeline Observability, Payment Reconciliation & Audit Log")
    p1, p2, p3 = st.columns(3)
    p1.metric("Captured Payments", f"${kpis['captured_payments']:,.2f}")
    p2.metric("Refunded Amount", f"${kpis['refunded_amount']:,.2f}")
    variance = round(kpis["net_recognized_revenue"] - kpis["captured_payments"], 2)
    p3.metric("Revenue vs Captured Variance", f"${variance:,.2f}")

    if not dataset.audit_runs.empty:
        st.dataframe(dataset.audit_runs.tail(25), use_container_width=True)
    else:
        st.info(
            "No persisted audit runs found in `monitoring/audit_log.jsonl` yet; "
            "run `python -m scripts.orchestrate_e2e` to generate pipeline audit telemetry."
        )
