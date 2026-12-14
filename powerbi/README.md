# Power BI Enterprise Semantic Model & Report Specifications

Power BI Desktop `.pbix` files are proprietary ZIP archives that should never be fabricated manually. Instead, this folder provides **complete, version-controllable, Power BI Desktop / Developer Mode (PBIP / TMSL / Tabular Editor) compatible artifacts** covering all six reporting areas, backed by the same analytical definitions implemented in the live local Streamlit dashboard (`dashboard/app.py`).

## Contents
- `model.bim`: Tabular Model Scripting Language (TMSL) semantic model defining tables, relationships, KPI measures, incremental refresh partitions, and Row-Level Security (RLS) roles.
- `dax/measures_and_rls.dax`: Full catalog of DAX measures including Time Intelligence (`TOTALYTD`, `SAMEPERIODLASTYEAR`, `DATEADD`), cohort/retention KPIs, financial reconciliation, and RLS filter predicates.
- `power_query/transform_marts.pq`: Reusable Power Query M connectors targeting Snowflake (`MARTS.VW_POWERBI_EXECUTIVE_ORDERS` via `BI_REPORTING_WH`) and local PostgreSQL (`analytics_dw_marts`) with query folding preserved.
- `reports/six_report_areas_spec.md`: Page-by-page wireframe specifications, slicers, drill-through targets, tooltips, and source SQL bindings for all 6 report pages.
