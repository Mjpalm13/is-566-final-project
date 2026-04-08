# etl/load.py
import os
import time
import tempfile

def _ensure_raw_table_exists(table_name: str, connection):
    """
    Create required raw tables if missing.
    Kept in-code to make the pipeline easier to reset/re-run.
    """
    table = table_name.lower()
    ddl_map = {
        "orders_raw": """
CREATE TABLE IF NOT EXISTS orders_raw (
    sales_order_id VARCHAR,
    revision_number INT,
    status VARCHAR,
    online_order_flag BOOLEAN,
    sales_order_number VARCHAR,
    purchase_order_number VARCHAR,
    account_number VARCHAR,
    customer_id VARCHAR,
    sales_person_id VARCHAR,
    territory_id VARCHAR,
    bill_to_address_id VARCHAR,
    ship_to_address_id VARCHAR,
    ship_method_id VARCHAR,
    credit_card_id VARCHAR,
    credit_card_approval_code VARCHAR,
    currency_rate_id VARCHAR,
    sub_total DECIMAL(18, 2),
    tax_amt DECIMAL(18, 2),
    freight DECIMAL(18, 2),
    total_due DECIMAL(18, 2),
    comment VARCHAR,
    due_date TIMESTAMP,
    order_date TIMESTAMP,
    ship_date TIMESTAMP,
    last_modified TIMESTAMP
);
""",
        "order_details_raw": """
CREATE TABLE IF NOT EXISTS order_details_raw (
    sales_order_detail_id VARCHAR,
    sales_order_id VARCHAR,
    carrier_tracking_number VARCHAR,
    order_qty INT,
    product_id VARCHAR,
    special_offer_id VARCHAR,
    unit_price DECIMAL(18, 2),
    unit_price_discount DECIMAL(18, 2),
    line_total DECIMAL(18, 2),
    last_modified TIMESTAMP
);
""",
        "chat_logs_raw": """
CREATE TABLE IF NOT EXISTS chat_logs_raw (
    raw VARIANT
);
""",
    }

    ddl = ddl_map.get(table)
    if not ddl:
        return

    cs = connection.cursor()
    try:
        cs.execute(ddl)
    finally:
        cs.close()

def upload_dataframe_to_stage(df, label, stage_name, run_time, file_format="csv"):
    from utils.connections import get_snowflake_connection

    filename = f"{label}_{run_time.strftime('%Y%m%d_%H%M%S')}.{file_format}"
    with tempfile.TemporaryDirectory() as tmpdir:
        file_path = os.path.join(tmpdir, filename)

        if file_format == "csv":
            df.to_csv(file_path, index=False, na_rep='')
        elif file_format == "json":
            df.to_json(file_path, orient="records", lines=True)
        else:
            raise ValueError("Unsupported file format for Snowflake upload.")

        print(f"Uploading {filename} to Snowflake stage {stage_name}")

        SNOWFLAKE_SCHEMA=os.getenv("SNOWFLAKE_SCHEMA")

        conn = get_snowflake_connection()
        cs = conn.cursor()
        try:
            cs.execute(f"CREATE SCHEMA IF NOT EXISTS {SNOWFLAKE_SCHEMA};")
            cs.execute(f"CREATE STAGE IF NOT EXISTS {stage_name};")
            cs.execute(f"PUT file://{file_path} @{stage_name}/ OVERWRITE = TRUE")
        finally:
            cs.close()
            conn.close()


def copy_stage_to_table(stage_name, table_name, file_format="CSV", connection=None):
    """
    Execute COPY INTO command to load staged files into a raw table.

    Args:
        stage_name: Name of Snowflake stage (e.g., "orders_stage")
        table_name: Target raw table name (e.g., "orders_raw")
        file_format: File format (CSV or JSON)
        connection: Snowflake connector connection object

    Returns:
        dict with keys: rows_copied, rows_skipped, execution_time_sec, status, error_message
    """
    from utils.connections import get_snowflake_connection

    start = time.time()
    fmt = (file_format or "CSV").upper()

    metrics = {
        "rows_copied": 0,
        "rows_skipped": 0,
        "execution_time_sec": 0.0,
        "status": "error",
        "error_message": None,
    }

    conn = connection or get_snowflake_connection()
    cs = conn.cursor()
    should_close = connection is None
    try:
        _ensure_raw_table_exists(table_name, conn)

        if fmt == "CSV":
            copy_sql = f"""
COPY INTO {table_name}
FROM @{stage_name}/
FILE_FORMAT = (
  TYPE = CSV
  SKIP_HEADER = 1
  FIELD_OPTIONALLY_ENCLOSED_BY = '"'
  NULL_IF = ('', 'NULL', 'null')
  EMPTY_FIELD_AS_NULL = TRUE
  TRIM_SPACE = TRUE
)
ON_ERROR = CONTINUE
"""
        elif fmt == "JSON":
            # chat_logs_raw has a single VARIANT column named raw
            copy_sql = f"""
COPY INTO {table_name} (raw)
FROM (SELECT $1 FROM @{stage_name}/)
FILE_FORMAT = (TYPE = JSON)
ON_ERROR = CONTINUE
"""
        else:
            raise ValueError(f"Unsupported file_format: {file_format}")

        cs.execute(copy_sql)
        results = cs.fetchall() or []

        rows_parsed_total = 0
        rows_loaded_total = 0
        error_messages = []

        for row in results:
            # COPY INTO returns one row per file:
            # (file, status, rows_parsed, rows_loaded, error_limit, errors_seen, first_error, ...)
            status = (row[1] if len(row) > 1 else None) or ""
            rows_parsed = int(row[2]) if len(row) > 2 and row[2] is not None else 0
            rows_loaded = int(row[3]) if len(row) > 3 and row[3] is not None else 0

            rows_parsed_total += rows_parsed
            rows_loaded_total += rows_loaded

            if str(status).upper() not in {"LOADED", "LOAD_COMPLETED"}:
                first_error = row[6] if len(row) > 6 else None
                if first_error:
                    error_messages.append(str(first_error))

        metrics["rows_copied"] = rows_loaded_total
        metrics["rows_skipped"] = max(rows_parsed_total - rows_loaded_total, 0)
        metrics["execution_time_sec"] = round(time.time() - start, 3)

        if error_messages:
            metrics["status"] = "error"
            metrics["error_message"] = "; ".join(error_messages[:3])
        else:
            metrics["status"] = "success"

        return metrics
    except Exception as e:
        metrics["execution_time_sec"] = round(time.time() - start, 3)
        metrics["status"] = "error"
        metrics["error_message"] = str(e)
        return metrics
    finally:
        cs.close()
        if should_close:
            conn.close()


def clean_stage(stage_name, connection=None):
    """
    Execute REMOVE command to delete staged files after successful loading.

    Args:
        stage_name: Name of Snowflake stage to clean
        connection: Snowflake connector connection object

    Returns:
        dict with keys: files_removed, execution_time_sec, status, error_message
    """
    from utils.connections import get_snowflake_connection

    start = time.time()
    metrics = {
        "files_removed": 0,
        "execution_time_sec": 0.0,
        "status": "error",
        "error_message": None,
    }

    conn = connection or get_snowflake_connection()
    cs = conn.cursor()
    should_close = connection is None
    try:
        cs.execute(f"REMOVE @{stage_name}/")
        results = cs.fetchall() or []

        # REMOVE returns one row per file:
        # (name, result, size, message)
        removed = 0
        for row in results:
            result = (row[1] if len(row) > 1 else "") or ""
            if str(result).lower() == "removed":
                removed += 1

        metrics["files_removed"] = removed
        metrics["execution_time_sec"] = round(time.time() - start, 3)
        metrics["status"] = "success"
        return metrics
    except Exception as e:
        metrics["execution_time_sec"] = round(time.time() - start, 3)
        metrics["status"] = "error"
        metrics["error_message"] = str(e)
        return metrics
    finally:
        cs.close()
        if should_close:
            conn.close()
