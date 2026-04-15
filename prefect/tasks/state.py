from __future__ import annotations

import inspect
import json
import os
from pathlib import Path
from typing import Any

import anyio
from prefect.variables import Variable


def _watermark_file_path() -> Path:
    return Path(os.getenv("WEB_ANALYTICS_WATERMARK_FILE", ".web_analytics_watermark.json"))


def _read_local_watermark(name: str, default: Any = None) -> Any:
    path = _watermark_file_path()
    if not path.exists():
        return default
    try:
        data = json.loads(path.read_text())
    except Exception:
        return default
    return data.get(name, default)


def _write_local_watermark(name: str, value: Any) -> None:
    path = _watermark_file_path()
    data: dict[str, Any] = {}
    if path.exists():
        try:
            data = json.loads(path.read_text())
        except Exception:
            data = {}
    data[name] = value
    path.write_text(json.dumps(data, indent=2, sort_keys=True))


def get_prefect_variable(name: str, default: Any = None) -> Any:
    """
    Prefect Variables are async in some Prefect 2.x versions and sync in others.
    This helper normalizes access for both local runs and worker execution.
    """

    try:
        result = Variable.get(name, default=default)
        if inspect.isawaitable(result):
            async def _await() -> Any:
                return await result  # type: ignore[misc]

            return anyio.run(_await)
        return result
    except Exception:
        # Enables local `python -m flows.web_analytics_flow` runs without a Prefect server.
        return _read_local_watermark(name, default=default)


def set_prefect_variable(name: str, value: Any) -> None:
    try:
        result = Variable.set(name, value)
        if inspect.isawaitable(result):
            async def _await() -> None:
                await result  # type: ignore[misc]

            anyio.run(_await)
    except Exception:
        _write_local_watermark(name, value)

