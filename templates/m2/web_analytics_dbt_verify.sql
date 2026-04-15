-- Task 3.6 verification queries (run in Snowflake Snowsight)

SELECT COUNT(*) FROM dbt_dev.stg_web_analytics;
SELECT * FROM dbt_dev.int_web_analytics_with_customers LIMIT 10;

