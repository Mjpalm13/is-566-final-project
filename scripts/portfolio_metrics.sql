-- =============================================================================
-- Portfolio metrics — reproducible Snowflake SQL (README Key metrics table)
-- =============================================================================
-- Run in a Snowflake worksheet (or SnowSQL) with a role that can read the same
-- objects your dbt dev target uses.
--
-- 1) Set context (replace placeholders with your values from .env / profiles):
--    USE ROLE <SNOWFLAKE_ROLE>;
--    USE WAREHOUSE <SNOWFLAKE_WAREHOUSE>;
--    USE DATABASE <SNOWFLAKE_DATABASE>;   -- e.g. the database in profiles.yml target
--
-- 2) The statements below mirror the counts documented in README.md, which were
--    originally verified with:
--      cd dbt && set -a && source ../.env && set +a
--      uv run dbt show --inline "select count(*) as c from {{ source('real_time','orders_raw') }}"
--    (and equivalent `source()` / `ref()` calls for each row).
--
-- Raw layer (RAW_EXT) — Milestones 1 & 2
SELECT 'RAW_EXT.orders_raw' AS metric, COUNT(*) AS row_count FROM RAW_EXT.orders_raw;
SELECT 'RAW_EXT.order_details_raw' AS metric, COUNT(*) AS row_count FROM RAW_EXT.order_details_raw;
SELECT 'RAW_EXT.chat_logs_raw' AS metric, COUNT(*) AS row_count FROM RAW_EXT.chat_logs_raw;
SELECT 'RAW_EXT.web_analytics_raw' AS metric, COUNT(*) AS row_count FROM RAW_EXT.web_analytics_raw;

-- Upstream application schemas (see `dbt/models-m1/staging/sources.yml`: `database: is566`).
-- If your Snowflake account uses a different database name for those shared schemas, edit the qualifier.
SELECT 'old_mktg.sales_order_raw' AS metric, COUNT(*) AS row_count FROM is566.old_mktg.sales_order_raw;
SELECT 'adventure_prod_db.customer_prod_db' AS metric, COUNT(*) AS row_count
FROM is566.adventure_prod_db.customer_prod_db;

-- Staging / curated (ANALYTICS) — requires `dbt build` so tables exist
SELECT 'ANALYTICS.stg_adventure_db__customers' AS metric, COUNT(*) AS row_count
FROM ANALYTICS.stg_adventure_db__customers;
SELECT 'ANALYTICS.stg_real_time__chat_logs' AS metric, COUNT(*) AS row_count
FROM ANALYTICS.stg_real_time__chat_logs;
SELECT 'ANALYTICS.stg_ecom__sales_orders' AS metric, COUNT(*) AS row_count
FROM ANALYTICS.stg_ecom__sales_orders;
