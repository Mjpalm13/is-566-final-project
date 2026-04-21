#!/usr/bin/env python3
"""
dbt MCP Server Demo Client

Connects to a dbt MCP server over SSE and walks through the core "agent"
workflow: discover tools, list models, inspect a node, compile SQL, and
explore lineage.

Usage:
    uv run python demo_client.py

The MCP server must be reachable at MCP_SERVER_URL (defaults to the local
Docker Compose mapping):
    http://localhost:8000/sse
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import textwrap
import traceback
from datetime import datetime
from pathlib import Path

from dotenv import load_dotenv
from mcp.client.session import ClientSession
from mcp.client.sse import sse_client
from mcp.types import CallToolResult, TextContent

# -------------------------------------------------------------------
# Configuration
# -------------------------------------------------------------------
REPO_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(REPO_ROOT / ".env")

MCP_SERVER_URL = os.environ.get("MCP_SERVER_URL", "http://localhost:8000/sse")
OUTPUT_LOG = "demo_output.log"

# Pick a model that should have a non-empty description in the manifest.
# (If this model doesn't exist in your project, Step 4+ will still attempt
# graceful fallbacks.)
DEFAULT_DETAIL_NODE_ID = os.environ.get(
    "DBT_MCP_DEMO_NODE_ID", "stg_adventure_db__inventory"
)


# -------------------------------------------------------------------
# Helper: log to both console and file
# -------------------------------------------------------------------
log_lines: list[str] = []


def log(message: str) -> None:
    """Print to console and capture for log file."""
    timestamp = datetime.now().strftime("%H:%M:%S")
    line = f"[{timestamp}] {message}"
    print(line)
    log_lines.append(line)


def save_log() -> None:
    """Write all captured output to the log file."""
    with open(OUTPUT_LOG, "w", encoding="utf-8") as f:
        f.write(f"dbt MCP Demo Output - {datetime.now().isoformat()}\n")
        f.write("=" * 60 + "\n\n")
        for line in log_lines:
            f.write(line + "\n")
    log(f"Output saved to {OUTPUT_LOG}")


def _text_from_tool_result(result: CallToolResult) -> str:
    parts: list[str] = []
    for block in result.content:
        if isinstance(block, TextContent):
            parts.append(block.text)
        else:
            parts.append(str(block))
    return "\n".join(parts).strip()


def _maybe_parse_json(text: str) -> object | None:
    if not text:
        return None
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return None


def _log_json(label: str, payload: object, *, limit: int = 8000) -> None:
    try:
        rendered = json.dumps(payload, indent=2, sort_keys=True)
    except TypeError:
        rendered = str(payload)
    if len(rendered) > limit:
        rendered = rendered[:limit] + "\n... (truncated)"
    log(f"{label}:\n{rendered}")


async def _call_tool_safe(
    session: ClientSession, name: str, arguments: dict[str, object] | None = None
) -> CallToolResult:
    return await session.call_tool(name, arguments or {})


def _fqn_tail(fqn_line: str) -> str:
    # Example:
    # adventure.staging.ecom.stg_ecom__sales_orders -> stg_ecom__sales_orders
    return fqn_line.strip().split(".")[-1] if fqn_line.strip() else fqn_line.strip()


# -------------------------------------------------------------------
# Demo Steps
# -------------------------------------------------------------------


async def run_demo() -> None:
    log("=" * 60)
    log("dbt MCP Server Demo")
    log("=" * 60)
    log(f"MCP_SERVER_URL={MCP_SERVER_URL}")
    log("")

    log("Step 1: Connecting to dbt MCP server...")
    try:
        async with sse_client(MCP_SERVER_URL) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()
                log("Connected + session.initialize() OK")

                # ----- STEP 2: List available tools -----
                log("")
                log("Step 2: Listing available tools...")
                try:
                    tools = await session.list_tools()
                    log(f"Tool count: {len(tools.tools)}")
                    for tool in sorted(tools.tools, key=lambda t: t.name):
                        desc = (tool.description or "").replace("\n", " ").strip()
                        if len(desc) > 160:
                            desc = desc[:157] + "..."
                        log(f"  - {tool.name}: {desc}")
                except Exception as e:
                    log(f"Step 2 failed: {e}")
                    log(traceback.format_exc())

                # ----- STEP 3: List all dbt models -----
                log("")
                log("Step 3: Discovering dbt models...")
                model_fqns: list[str] = []
                try:
                    listed = await _call_tool_safe(
                        session, "list", {"resource_type": ["model"]}
                    )
                    if listed.isError:
                        log(f"list tool returned isError=True: {_text_from_tool_result(listed)}")
                    else:
                        text = _text_from_tool_result(listed)
                        model_fqns = [ln for ln in text.splitlines() if ln.strip()]
                        log(f"Found {len(model_fqns)} models (FQNs). Showing up to 50:")
                        for fqn in model_fqns[:50]:
                            log(f"  - {fqn}")
                        if len(model_fqns) > 50:
                            log(f"  ... ({len(model_fqns) - 50} more)")

                        # The `list` tool returns FQNs only (no descriptions). Pull descriptions
                        # from the manifest via `get_node_details_dev` so Step 3 matches the
                        # assignment rubric ("models with descriptions").
                        log("")
                        log("Model descriptions (from get_node_details_dev):")
                        for fqn in model_fqns:
                            node_id = _fqn_tail(fqn)
                            try:
                                dres = await _call_tool_safe(
                                    session,
                                    "get_node_details_dev",
                                    {"node_id": node_id},
                                )
                                dtxt = _text_from_tool_result(dres)
                                if dres.isError:
                                    log(f"  - {node_id}: (details error) {textwrap.shorten(dtxt, width=240, placeholder='...')}")
                                    continue
                                pdata = _maybe_parse_json(dtxt)
                                if isinstance(pdata, dict):
                                    desc = str(pdata.get("description") or "").strip()
                                    if not desc:
                                        desc = "(no model description in manifest)"
                                    log(
                                        f"  - {node_id}: "
                                        f"{textwrap.shorten(desc, width=260, placeholder='...')}"
                                    )
                                else:
                                    log(f"  - {node_id}: (unparseable details)")
                            except Exception as e_one:
                                log(f"  - {node_id}: (exception) {e_one}")
                except Exception as e:
                    log(f"Step 3 failed: {e}")
                    log(traceback.format_exc())

                # ----- STEP 4: Get details on a specific model -----
                log("")
                log("Step 4: Getting details for a specific model...")
                detail_node_id = DEFAULT_DETAIL_NODE_ID
                unique_id: str | None = None
                try:
                    details = await _call_tool_safe(
                        session, "get_node_details_dev", {"node_id": detail_node_id}
                    )
                    detail_text = _text_from_tool_result(details)
                    if details.isError:
                        log(f"get_node_details_dev failed: {detail_text}")
                    else:
                        parsed = _maybe_parse_json(detail_text)
                        if isinstance(parsed, dict):
                            unique_id = str(parsed.get("unique_id") or "")
                            desc = parsed.get("description")
                            log(
                                f"Model: {parsed.get('name')} "
                                f"(unique_id={unique_id})"
                            )
                            log(f"Description: {desc!r}")
                            deps = (parsed.get("depends_on") or {}).get("nodes") or []
                            tests = parsed.get("tests") or []
                            log(f"depends_on.nodes count: {len(deps)}")
                            if deps:
                                _log_json("depends_on.nodes (sample)", deps[:25])
                            log(f"tests count: {len(tests)}")
                            if tests:
                                _log_json("tests (sample)", tests[:25])

                            cols = parsed.get("columns") or {}
                            if isinstance(cols, dict) and cols:
                                col_preview = {
                                    k: v for k, v in list(cols.items())[:10]
                                }
                                _log_json("columns (first 10)", col_preview)
                            else:
                                log("columns: (none returned in this manifest snapshot)")
                        else:
                            log("Node details (unparsed):")
                            log(textwrap.shorten(detail_text, width=8000, placeholder="..."))
                except Exception as e:
                    log(f"Step 4 failed: {e}")
                    log(traceback.format_exc())

                # ----- STEP 5: Compile SQL for a model -----
                log("")
                log("Step 5: Compiling SQL for a model...")
                try:
                    compiled = await _call_tool_safe(
                        session,
                        "compile",
                        {"node_selection": detail_node_id},
                    )
                    ctext = _text_from_tool_result(compiled)
                    if compiled.isError:
                        log(f"compile failed: {ctext}")
                    else:
                        preview = ctext if len(ctext) <= 8000 else ctext[:8000] + "\n... (truncated)"
                        log("Compiled SQL preview:")
                        for line in preview.splitlines():
                            log(f"  {line}")
                except Exception as e:
                    log(f"Step 5 failed: {e}")
                    log(traceback.format_exc())

                # ----- STEP 6: Explore model lineage -----
                log("")
                log("Step 6: Exploring model lineage...")
                try:
                    if not unique_id:
                        # Best-effort fallback if JSON parsing failed
                        unique_id = f"model.adventure.{detail_node_id}"

                    lineage = await _call_tool_safe(
                        session,
                        "get_lineage_dev",
                        {"unique_id": unique_id, "depth": 2},
                    )
                    ltext = _text_from_tool_result(lineage)
                    if lineage.isError:
                        log(f"get_lineage_dev failed: {ltext}")
                    else:
                        lparsed = _maybe_parse_json(ltext)
                        if isinstance(lparsed, dict):
                            _log_json("lineage", lparsed)
                        else:
                            log("Lineage (unparsed):")
                            log(textwrap.shorten(ltext, width=8000, placeholder="..."))
                except Exception as e:
                    log(f"Step 6 failed: {e}")
                    log(traceback.format_exc())

    except Exception as e:
        log(f"Fatal connection/session error: {e}")
        log(traceback.format_exc())
        raise

    log("")
    log("=" * 60)
    log("Demo complete!")
    log("=" * 60)


if __name__ == "__main__":
    try:
        asyncio.run(run_demo())
    except KeyboardInterrupt:
        log("\nDemo interrupted by user.")
    except Exception as e:
        log(f"\nError: {e}")
        log("Make sure the dbt MCP server is running and reachable at MCP_SERVER_URL.")
        log("Docker Compose example: docker compose up -d dbt-mcp")
        sys.exit(1)
    finally:
        save_log()
