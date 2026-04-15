from __future__ import annotations

import os
import uuid
from dataclasses import dataclass

import snowflake.connector
from prefect import get_run_logger, task


@dataclass(frozen=True)
class CopyResult:
    stage_path: str
    rows_loaded: int


def _connect():
    return snowflake.connector.connect(
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=os.environ["SNOWFLAKE_DATABASE"],
        role=os.environ.get("SNOWFLAKE_ROLE"),
        schema=os.environ.get("SNOWFLAKE_SCHEMA", "RAW_EXT"),
    )


def _qualified_stage() -> str:
    # Stage created by `prefect/snowflake_objects.sql`
    return os.getenv("WEB_ANALYTICS_STAGE", "RAW_EXT.WEB_ANALYTICS_STAGE")


def _qualified_table() -> str:
    return os.getenv("WEB_ANALYTICS_RAW_TABLE", "RAW_EXT.web_analytics_raw")


@task(
    name="stage_and_copy_into_snowflake",
    retries=3,
    retry_delay_seconds=10,
)
def stage_and_copy_into_snowflake(local_jsonl_path: str) -> CopyResult:
    """
    Upload JSONL to Snowflake internal stage and COPY INTO the raw table.
    Returns rows_loaded based on COPY INTO results.
    """
    logger = get_run_logger()
    stage = _qualified_stage()
    table = _qualified_table()

    run_id = uuid.uuid4().hex[:12]
    remote_name = f"web_analytics/{run_id}/events.jsonl"
    stage_path = f"@{stage}/{remote_name}"

    with _connect() as conn:
        with conn.cursor() as cur:
            # Ensure we're using correct DB/schema for unqualified objects.
            cur.execute(f"USE DATABASE {os.environ['SNOWFLAKE_DATABASE']}")
            cur.execute(f"USE SCHEMA {os.environ.get('SNOWFLAKE_SCHEMA', 'RAW_EXT')}")

            put_sql = (
                f"PUT file://{local_jsonl_path} @{stage}/{remote_name} "
                "AUTO_COMPRESS=FALSE OVERWRITE=TRUE"
            )
            logger.info("Uploading file to stage: %s", stage_path)
            cur.execute(put_sql)

            copy_sql = f"""
COPY INTO {table}
  (customer_id, product_id, session_id, page_url, event_type, event_timestamp, _file_name)
FROM (
  SELECT
    $1:customer_id::INT,
    $1:product_id::INT,
    $1:session_id::VARCHAR,
    $1:page_url::VARCHAR,
    $1:event_type::VARCHAR,
    TO_TIMESTAMP_NTZ($1:event_timestamp::VARCHAR),
    METADATA$FILENAME
  FROM @{stage}/{remote_name}
)
FILE_FORMAT = (TYPE = JSON)
ON_ERROR = 'CONTINUE'
"""
            logger.info("COPY INTO raw table: %s", table)
            cur.execute(copy_sql)
            results = cur.fetchall() or []

            # COPY results include rows_loaded per file; sum them.
            rows_loaded = 0
            for row in results:
                # Typical format: (file, status, rows_parsed, rows_loaded, ...)
                try:
                    rows_loaded += int(row[3])
                except Exception:
                    continue

            logger.info("COPY INTO completed. rows_loaded=%s stage_path=%s", rows_loaded, stage_path)
            return CopyResult(stage_path=stage_path, rows_loaded=rows_loaded)


@task(name="cleanup_stage_file")
def cleanup_stage_file(stage_path: str) -> None:
    logger = get_run_logger()
    stage_path_clean = stage_path.strip()
    if not stage_path_clean.startswith("@"):
        raise ValueError(f"Expected stage path like '@STAGE/path', got {stage_path_clean}")

    with _connect() as conn:
        with conn.cursor() as cur:
            logger.info("Removing staged file: %s", stage_path_clean)
            cur.execute(f"REMOVE {stage_path_clean}")

