-- ==============================================================================
-- Unity Catalog Audit Logging & Table Lineage Inspection Queries
-- NOTE: Requires Unity Catalog `system.access.*` system tables enabled in Azure Databricks.
-- Documented mappings are maintained in `governance/data_dictionary.csv`.
-- ==============================================================================

-- 1. Recent access audit events on PII Silver customers table
SELECT
    event_time,
    user_identity.email AS actor_email,
    action_name,
    request_params.full_name_arg AS target_table,
    response.status_code
FROM system.access.audit
WHERE service_name = 'unityCatalog'
  AND request_params.full_name_arg LIKE 'retail_prod.silver.customers%'
ORDER BY event_time DESC
LIMIT 100;

-- 2. Upstream-to-downstream table lineage in Unity Catalog
SELECT
    source_table_full_name,
    target_table_full_name,
    entity_type,
    event_time
FROM system.access.table_lineage
WHERE source_table_catalog = 'retail_prod'
   OR target_table_catalog = 'retail_prod'
ORDER BY event_time DESC
LIMIT 200;
