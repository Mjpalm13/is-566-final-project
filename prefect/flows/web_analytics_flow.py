"""
Web Analytics Prefect Flow

Build a Prefect flow that ingests clickstream data from the Adventure Works
Web Analytics API into Snowflake. See milestone-2-instructions.md for
requirements and the API docs at your API_BASE_URL for the data contract.

API documentation endpoints:
    {API_BASE_URL}/          — Overview and endpoint listing
    {API_BASE_URL}/docs      — Swagger UI (interactive)
    {API_BASE_URL}/agent-docs — Agent-friendly markdown (paste into your AI tool)
    {API_BASE_URL}/example   — Single example event (inspect the data shape)
"""

from __future__ import annotations

import os
from datetime import timezone

from dotenv import load_dotenv
from prefect import flow, get_run_logger

from tasks.api import fetch_clickstream_events
from tasks.cleaning import clean_and_dedupe_events, write_events_jsonl
from tasks.snowflake_io import cleanup_stage_file, stage_and_copy_into_snowflake
from tasks.state import get_prefect_variable, set_prefect_variable


WATERMARK_VARIABLE_NAME = os.getenv("WEB_ANALYTICS_WATERMARK_VARIABLE", "web_analytics_since")


@flow(name="web_analytics_flow")
def web_analytics_flow() -> None:
    """
    End-to-end Milestone 2 flow:
    API -> clean/dedupe -> JSONL -> Snowflake stage -> COPY INTO -> cleanup -> watermark
    """
    logger = get_run_logger()

    api_base_url = os.getenv("API_BASE_URL")
    if not api_base_url:
        raise ValueError("Missing API_BASE_URL environment variable")

    since = get_prefect_variable(WATERMARK_VARIABLE_NAME, default=None)
    if isinstance(since, str) and since.strip() == "":
        since = None

    events = fetch_clickstream_events(api_base_url=api_base_url, since=since)
    cleaned, clean_stats = clean_and_dedupe_events(events)

    if not cleaned:
        logger.info("No cleaned events to load. Clean stats=%s", clean_stats)
        return

    jsonl_path = write_events_jsonl(cleaned)
    copy_result = stage_and_copy_into_snowflake(jsonl_path)

    # Only cleanup after a successful COPY task.
    cleanup_stage_file(copy_result.stage_path)

    # Update watermark based on max timestamp in the *cleaned* dataset.
    max_ts = max(e.event_timestamp_utc for e in cleaned).astimezone(timezone.utc)
    max_ts_str = max_ts.isoformat().replace("+00:00", "Z")
    set_prefect_variable(WATERMARK_VARIABLE_NAME, max_ts_str)

    try:
        os.remove(jsonl_path)
    except Exception:
        pass

    logger.info(
        "Run complete. fetched=%s cleaned=%s loaded=%s watermark=%s",
        clean_stats.get("input"),
        clean_stats.get("output"),
        copy_result.rows_loaded,
        max_ts_str,
    )


if __name__ == "__main__":
    # Enables local dev runs via:
    #   uv run python -m flows.web_analytics_flow
    load_dotenv()
    web_analytics_flow()
