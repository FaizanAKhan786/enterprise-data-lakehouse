-- ==============================================================================
-- Unity Catalog Security: RBAC, Dynamic Column Masking & Row-Level Filters
-- ==============================================================================

-- 1. Least-privilege RBAC grants
GRANT USE CATALOG ON CATALOG retail_prod TO `role_data_engineer`;
GRANT USE SCHEMA, SELECT, MODIFY ON SCHEMA retail_prod.bronze TO `role_data_engineer`;
GRANT USE SCHEMA, SELECT, MODIFY ON SCHEMA retail_prod.silver TO `role_data_engineer`;
GRANT USE SCHEMA, SELECT, MODIFY ON SCHEMA retail_prod.gold TO `role_data_engineer`;

GRANT USE CATALOG ON CATALOG retail_prod TO `role_analytics_engineer`;
GRANT USE SCHEMA, SELECT ON SCHEMA retail_prod.silver TO `role_analytics_engineer`;
GRANT USE SCHEMA, SELECT ON SCHEMA retail_prod.gold TO `role_analytics_engineer`;

GRANT USE CATALOG ON CATALOG retail_prod TO `role_bi_viewer`;
GRANT USE SCHEMA, SELECT ON SCHEMA retail_prod.gold TO `role_bi_viewer`;

-- 2. Dynamic PII Column Masking Functions
CREATE OR REPLACE FUNCTION retail_prod.governance.mask_customer_email(email STRING)
RETURNS STRING
RETURN CASE
    WHEN is_account_group_member('role_pii_privileged') THEN email
    ELSE regexp_replace(email, '(^[^@]{1,2})[^@]*(@.*$)', '$1***$2')
END;

CREATE OR REPLACE FUNCTION retail_prod.governance.mask_customer_name(val STRING)
RETURNS STRING
RETURN CASE
    WHEN is_account_group_member('role_pii_privileged') THEN val
    ELSE concat(substring(val, 1, 1), '***')
END;

ALTER TABLE retail_prod.silver.customers
    ALTER COLUMN email SET MASK retail_prod.governance.mask_customer_email;
ALTER TABLE retail_prod.silver.customers
    ALTER COLUMN first_name SET MASK retail_prod.governance.mask_customer_name;
ALTER TABLE retail_prod.silver.customers
    ALTER COLUMN last_name SET MASK retail_prod.governance.mask_customer_name;

-- 3. Row-Level Security Filter (Regional Analysts see only their assigned countries)
CREATE OR REPLACE FUNCTION retail_prod.governance.filter_country_access(country STRING)
RETURNS BOOLEAN
RETURN CASE
    WHEN is_account_group_member('role_global_exec') OR is_account_group_member('role_data_engineer') THEN TRUE
    WHEN is_account_group_member('role_analyst_mena') AND country IN ('QA', 'AE', 'SA') THEN TRUE
    WHEN is_account_group_member('role_analyst_apac') AND country IN ('SG', 'IN') THEN TRUE
    WHEN is_account_group_member('role_analyst_emea') AND country IN ('GB', 'DE') THEN TRUE
    WHEN is_account_group_member('role_analyst_na') AND country = 'US' THEN TRUE
    ELSE FALSE
END;

ALTER TABLE retail_prod.silver.orders
    SET ROW FILTER retail_prod.governance.filter_country_access ON (shipping_country);
