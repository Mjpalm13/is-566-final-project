-- Verify that the Prefect web analytics flow loaded data into the RAW table.
-- Run in Snowflake (Snowsight) after running the Prefect flow.

-- 1) Row count + timestamp range (step #4)
SELECT
  COUNT(*) AS row_count,
  MIN(event_timestamp) AS min_event_timestamp,
  MAX(event_timestamp) AS max_event_timestamp
FROM RAW_EXT.web_analytics_raw;







-- 2) Sample rows (prof's "SELECT *, LIMIT 10" example)
SELECT *
FROM RAW_EXT.web_analytics_raw
ORDER BY event_timestamp DESC
LIMIT 10;

