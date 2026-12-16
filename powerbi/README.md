# Power BI Semantic Model & Report Specifications

Version-controllable Power BI Developer Mode (TMSL / DAX / Power Query M) artifacts covering the six retail report areas, backed by the same KPI definitions used in `dashboard/app.py`.

## Contents
- `model.bim`: Tabular Model Scripting Language (TMSL) semantic model defining tables, relationships, KPI measures, incremental refresh partitions, and Row-Level Security (RLS) roles.
- `dax/measures_and_rls.dax`: DAX measure catalog including Time Intelligence (`TOTALYTD`, `SAMEPERIODLASTYEAR`, `DATEADD`), cohort/retention KPIs, financial reconciliation, and RLS filter predicates.
- `power_query/transform_marts.pq`: Reusable Power Query M connectors targeting Snowflake (`MARTS.VW_POWERBI_EXECUTIVE_ORDERS` via `BI_REPORTING_WH`) and PostgreSQL (`analytics_dw_marts`) with query folding preserved.
- `reports/six_report_areas_spec.md`: Wireframe specifications, slicers, drill-through targets, tooltips, and source SQL bindings for all 6 report pages.
