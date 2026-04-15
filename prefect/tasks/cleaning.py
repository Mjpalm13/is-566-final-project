from __future__ import annotations

import json
import os
import tempfile
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Iterable

from prefect import get_run_logger, task


ALLOWED_EVENT_TYPES = {"page_view", "click", "add_to_cart", "purchase"}


def _parse_iso8601_utc(value: str) -> datetime:
    # Accept "...Z" and explicit offsets.
    v = value.strip()
    if v.endswith("Z"):
        v = v[:-1] + "+00:00"
    dt = datetime.fromisoformat(v)
    if dt.tzinfo is None:
        # Treat naive timestamps as UTC.
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


@dataclass(frozen=True)
class CleanedEvent:
    customer_id: int
    product_id: int
    session_id: str
    page_url: str | None
    event_type: str | None
    event_timestamp_utc: datetime

    def to_json_obj(self) -> dict[str, Any]:
        # Keep timestamps explicit UTC for deterministic parsing during COPY.
        ts = self.event_timestamp_utc.replace(tzinfo=timezone.utc).isoformat().replace("+00:00", "Z")
        return {
            "customer_id": self.customer_id,
            "product_id": self.product_id,
            "session_id": self.session_id,
            "page_url": self.page_url,
            "event_type": self.event_type,
            "event_timestamp": ts,
        }


@task(name="clean_and_dedupe_events")
def clean_and_dedupe_events(events: Iterable[dict[str, Any]]) -> tuple[list[CleanedEvent], dict[str, int]]:
    logger = get_run_logger()

    cleaned: list[CleanedEvent] = []
    stats = {
        "input": 0,
        "dropped_missing_required": 0,
        "dropped_bad_cast": 0,
        "dropped_bad_timestamp": 0,
        "dropped_bad_event_type": 0,
        "dropped_duplicate": 0,
        "output": 0,
    }

    seen: set[tuple[Any, ...]] = set()

    for e in events:
        stats["input"] += 1

        try:
            customer_id = e.get("customer_id", None)
            product_id = e.get("product_id", None)
            session_id = e.get("session_id", None)
            ts_raw = e.get("timestamp", None) or e.get("event_timestamp", None)
        except Exception:
            stats["dropped_missing_required"] += 1
            continue

        if customer_id is None or product_id is None or session_id in (None, "") or ts_raw in (None, ""):
            stats["dropped_missing_required"] += 1
            continue

        try:
            customer_id_i = int(customer_id)
            product_id_i = int(product_id)
            session_id_s = str(session_id)
        except Exception:
            stats["dropped_bad_cast"] += 1
            continue

        try:
            ts = _parse_iso8601_utc(str(ts_raw))
        except Exception:
            stats["dropped_bad_timestamp"] += 1
            continue

        page_url = e.get("page_url", None)
        if page_url is not None:
            page_url = str(page_url)

        event_type = e.get("event_type", None)
        if event_type is not None:
            event_type = str(event_type)

        if event_type is not None and event_type not in ALLOWED_EVENT_TYPES:
            stats["dropped_bad_event_type"] += 1
            continue

        dedupe_key = (customer_id_i, product_id_i, session_id_s, event_type, str(ts_raw), page_url)
        if dedupe_key in seen:
            stats["dropped_duplicate"] += 1
            continue
        seen.add(dedupe_key)

        cleaned.append(
            CleanedEvent(
                customer_id=customer_id_i,
                product_id=product_id_i,
                session_id=session_id_s,
                page_url=page_url,
                event_type=event_type,
                event_timestamp_utc=ts,
            )
        )

    stats["output"] = len(cleaned)
    logger.info("Cleaned events: input=%s output=%s dropped=%s", stats["input"], stats["output"], stats["input"] - stats["output"])
    return cleaned, stats


@task(name="write_events_jsonl")
def write_events_jsonl(events: list[CleanedEvent]) -> str:
    """
    Write events as newline-delimited JSON (JSONL) and return local file path.
    """
    logger = get_run_logger()
    if not events:
        raise ValueError("No events to write")

    tmp_dir = os.getenv("TMPDIR", None)
    fd, path = tempfile.mkstemp(prefix="web_analytics_", suffix=".jsonl", dir=tmp_dir)
    os.close(fd)

    with open(path, "w", encoding="utf-8") as f:
        for e in events:
            f.write(json.dumps(e.to_json_obj(), separators=(",", ":"), ensure_ascii=False))
            f.write("\n")

    logger.info("Wrote %s cleaned events to %s", len(events), path)
    return path

