from __future__ import annotations

from typing import Any

import requests
from prefect import task, get_run_logger


@task(
    name="fetch_clickstream_events",
    retries=5,
    retry_delay_seconds=5,
)
def fetch_clickstream_events(
    api_base_url: str,
    since: str | None,
    timeout_seconds: int = 30,
) -> list[dict[str, Any]]:
    """
    Fetch clickstream events from the REST API. Uses Prefect retries for:
    - timeouts / transient network failures
    - rate limits (429)
    - transient 5xx errors
    """

    logger = get_run_logger()
    url = api_base_url.rstrip("/") + "/analytics/clickstream"
    params = {"since": since} if since else None

    try:
        resp = requests.get(url, params=params, timeout=timeout_seconds)
    except requests.Timeout as e:
        logger.warning("API request timed out. since=%s", since)
        raise e
    except requests.RequestException as e:
        logger.warning("API request failed. since=%s error=%s", since, str(e))
        raise e

    if resp.status_code == 429:
        logger.warning("API rate limited (429). Will retry. since=%s", since)
        raise RuntimeError("Rate limited (429)")

    if 500 <= resp.status_code < 600:
        logger.warning("API server error (%s). Will retry. since=%s", resp.status_code, since)
        raise RuntimeError(f"Server error {resp.status_code}")

    resp.raise_for_status()

    data = resp.json()
    if not isinstance(data, list):
        raise ValueError(f"Expected list response, got {type(data)}")

    logger.info("Fetched %s events from API. since=%s", len(data), since)
    return data

