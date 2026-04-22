# Adventure Works Analytics Data Platform

> End-to-end analytics stack that ingests **PostgreSQL** sales data, **MongoDB** support chats, and a **REST web-analytics API** into **Snowflake**, models them with **dbt** (staging + intermediate), orchestrates API loads with **Prefect**, validates with **tests and source freshness**, and exposes the dbt project to **AI agents via dbt MCP** over SSE.

---

## Architecture

Diagram style: **grey column headers**, **white panels + orange borders**, strict **left-to-right** stages (**Sources → Ingestion → Data warehouse (Snowflake) → Transformation → Access → Consumers**). **Solid arrows** show **data and orchestration** between layers (sources to ingestion, processor to stages, **COPY INTO** into **RAW_EXT**, **RAW_EXT** to **dbt**, marts to **BI**, MCP to **agents**). A **wider Transformation** column fits **dbt** layers; a **dashed frame** groups **models + tests + freshness**. One **horizontal spine** under the columns plus **ELT pipeline (Snowflake + dbt)**. **Prefect** sits in **Ingestion** (orchestrates the Dockerized Python processor and REST-to-stage flows). **Access** is **dbt Cloud** and **MCP** only.

![Architecture diagram](screenshots/architecture.svg)

*Raster copy (slides / LMS that disallow SVG): `screenshots/architecture.png` — same diagram, exported from the SVG.*

**Caption:** **Data warehouse (Snowflake):** **internal stages** → **`COPY INTO`** → **`RAW_EXT`**. **Ingestion:** **Prefect** schedules **Python (Dockerized)** to land files on stages; **REST** loads are also **Prefect** flows. **Transformation (dbt):** **`stg_*` → `int_*` → `ANALYTICS`**, with **tests + source freshness (all models)** inside the dashed **dbt** group. **Access:** **dbt Cloud** (CI/CD, schedules) and **MCP (SSE :8000)**. **Consumers:** **BI dashboards** (SQL on Snowflake; Looker, Tableau, etc.) and **AI agents** (MCP client).

<details>
<summary>Mermaid (same flow — collapsible)</summary>

```mermaid
flowchart LR
  subgraph Sources["Sources"]
    PG[(PostgreSQL)]
    MG[(MongoDB)]
    API[[REST API]]
  end

  subgraph Ingestion["Ingestion"]
    PF[Prefect orchestration]
    P["Python processor (Dockerized)"]
    PF -->|schedules| P
  end

  subgraph Warehouse["Data warehouse (Snowflake)"]
    FS[Internal stages]
    RAW[RAW_EXT]
    FS -->|COPY INTO| RAW
  end

  subgraph Transformation["Transformation (dbt)"]
    S["stg_* staging / cleaning"]
    I["int_* enrichment / joins"]
    M[ANALYTICS curated]
    T["dbt tests + freshness (all models)"]
    S --> I --> M
  end

  subgraph Access["Access"]
    DC[dbt Cloud]
    MCP["MCP server (SSE :8000)"]
  end

  subgraph Consumers["Consumers"]
    AN["BI dashboards (Snowflake / BI tools)"]
    AG[AI agent]
  end

  PG --> P
  MG --> P
  API --> PF
  P -->|files to stage| FS
  PF -->|REST to stage| FS
  RAW -->|dbt builds| S
  M -->|SQL| AN
  MCP -->|agent interface SSE| AG

  S -.->|manifest| MCP
  S -.->|project| DC
  DC -.->|CI / docs| AN
```

</details>

---

## Problem Statement

Adventure Works already had **order and support** data spread across **PostgreSQL** (transactions) and **MongoDB** (chats), but leadership lacked a **single warehouse view** for cross-channel questions—and no trusted place to combine **pre-purchase browsing** with orders and customers.

This platform **lands raw data in Snowflake**, standardizes it through **staging models** (typed renames, keys, and cleaning), builds **intermediate** models for analytics-ready grains (e.g. orders-with-customers, web events-with-customers), and adds **tests and freshness** so downstream tools (BI, notebooks, or **MCP-connected agents**) do not have to reverse-engineer CSV exports or ad hoc spreadsheets.

---

## Tech Stack

| Layer | Technology | Why |
|-------|------------|-----|
| Source systems | **PostgreSQL**, **MongoDB**, **REST API** | Mirrors real heterogeneity: relational transactions, document chat payloads, and semi-structured clickstream JSON from an external API. |
| Extraction / load (M1) | **Python processor** (Docker) | Full control over **watermark-based** incremental pulls (`last_modified` in Postgres, Mongo cursor metadata) and **CSV/JSON → stage → `COPY INTO`**, matching how many teams land files before dbt. |
| Warehouse | **Snowflake** | **Compute/warehouse separation** helps control cost vs always-on OLTP; **VARIANT** + file formats suit Mongo JSON and API NDJSON; **internal stages** align with Prefect and processor file loads. |
| Transformation | **dbt** + **dbt Cloud** | **Version-controlled** SQL, **tests**, **docs**, **lineage**, and **CI/CD**—essential when agents (or juniors) generate SQL against your graphs. |
| Orchestration (M2) | **Prefect 2** | Lightweight **retries**, **scheduling**, and **structured logs** for API pagination/rate limits without operating a full Airflow cluster for one pipeline. |
| Agent access (M3) | **dbt MCP** (SSE) | Exposes **`list`**, **`get_node_details_dev`**, **`compile`**, **`get_lineage_dev`**, etc., so tools/agents discover **your** manifest-backed truth instead of guessing schema. |
| Containers | **Docker Compose** | One command brings up **mongo**, **postgres**, **generator**, **processor**, **Prefect**, **web-analytics-flow**, and **dbt-mcp** for reproducible demos and interviews. |

---

## Data Flow

**Ingestion:** The **generator** continuously inserts synthetic orders into Postgres; the **processor** reads **incremental** batches using stored **watermarks**, uploads CSV/JSON to Snowflake **internal stages**, and **`COPY INTO`** loads **`RAW_EXT.orders_raw`**, **`order_details_raw`**, and **`chat_logs_raw`**. Separately, the **Prefect** service pulls **web analytics** events from the REST API, writes NDJSON to a stage, and loads **`RAW_EXT.web_analytics_raw`**.

**Transformation:** **dbt** builds **staging** models—for example **`stg_real_time__chat_logs`**, **`stg_ecom__sales_orders`**, **`stg_adventure_db__customers`**, and **`stg_web_analytics`**—that cast keys, normalize timestamps, and document grain. **Intermediate** models such as **`int_sales_order_with_customers`** and **`int_web_analytics_with_customers`** join across those domains for customer-centric analytics. **Generic + singular SQL tests** enforce keys, relationships, and domain rules (inventory, campaigns, web events).

**Serving & governance:** Analysts (or agents) consume **`ANALYTICS`** tables. **dbt Cloud** runs scheduled builds and PR checks. **dbt MCP** serves the same project metadata to an agent client (`mcp/demo_client.py`) for discovery, **compiled SQL**, and **lineage**—useful for assisted exploration when documentation is honest about grains and nulls.

---

## Setup and run

### Prerequisites

- **Docker Desktop**
- **Snowflake** account + role that can create/use a warehouse and write to your dev database/schemas
- **Python 3.12+** (for local dbt / `uv`; the `dbt/` image pins **3.12** for `dbt-mcp` compatibility)
- **dbt Cloud** (optional but used in the course for scheduled jobs and CI)

### Quick start

```bash
# 1. Clone
git clone https://github.com/Mjpalm13/is-566-11-final-project-Mjpalm13.git
cd is-566-11-final-project-Mjpalm13

# 2. Configure secrets (never commit .env)
cp .env.sample .env
# Edit .env: Snowflake credentials, API URL, Prefect URL as needed.

# 3. Start local dependencies + pipelines
docker compose up --build -d

# 4. (Credit safety) run the processor on demand
# Set PROCESSOR_INTERVAL_SEC=0 in .env while iterating so Snowflake is not polled on a timer.

# 5. Build & test dbt models (from host, with .env loaded)
cd dbt
set -a && source ../.env && set +a   # bash — use your shell’s equivalent
uv run dbt build
uv run dbt test
uv run dbt source freshness
```

### After `docker compose up` — what to expect

- **Containers:** `docker compose ps` should show **mongo**, **postgres**, **generator**, **processor**, **prefect-server**, **prefect-worker**, **web-analytics-flow**, and (for M3) **dbt-mcp** as running or exited-on-purpose (processor may exit when `PROCESSOR_INTERVAL_SEC=0`).
- **Snowflake / dbt:** After `dbt build`, check **`ANALYTICS`** for `stg_*` / `int_*` tables and views; **`dbt test`** should end with **`Done. PASS=26 ... TOTAL=26`** when the project is fully built.
- **MCP (Milestone 3):** With **dbt-mcp** up, **`curl -sN --max-time 3 http://localhost:8000/sse`** should return an **`event: endpoint`** line; the demo client uses the same URL (`mcp/demo_client.py` → `MCP_SERVER_URL`).

### dbt MCP demo (Milestone 3)

```bash
# From repo root — requires dbt-mcp container healthy on localhost:8000
docker compose up -d dbt-mcp

cd mcp
uv sync
uv run python demo_client.py
# Logs: mcp/demo_output.log
```

### Environment variables

| Variable | Description |
|----------|-------------|
| `SNOWFLAKE_ACCOUNT` | Account locator (e.g. `xy12345.us-east-1`) |
| `SNOWFLAKE_USER` / `SNOWFLAKE_PASSWORD` | Interactive auth for dev |
| `SNOWFLAKE_WAREHOUSE` / `SNOWFLAKE_DATABASE` / `SNOWFLAKE_ROLE` | Target compute + database + role |
| `SNOWFLAKE_SCHEMA` | Raw schema (`RAW_EXT` in this project) |
| `PROCESSOR_INTERVAL_SEC` | `0` = run once; `>0` = periodic (watch Snowflake credits) |
| `API_BASE_URL` | Hosted web analytics API endpoint |
| `PREFECT_API_URL` | Inside Compose: `http://prefect-server:4200/api` |

See **`.env.sample`** for the full list and placeholders.

---

## Project milestones

### Milestone 1 — Core pipeline

Synthetic **Postgres** orders + **Mongo** chats → **Python ETL** → Snowflake **`RAW_EXT`** (`orders_raw`, `order_details_raw`, `chat_logs_raw`) → dbt **staging / intermediate** for e-commerce, AdventureDB dimensions, and real-time chat (**`stg_ecom__*`**, **`stg_adventure_db__*`**, **`stg_real_time__chat_logs`**, **`int_sales_order_line_items`**, etc.) with **data tests** (e.g. inventory, vendors, relationships).

### Milestone 2 — Orchestration, web analytics, quality

**Prefect** flow ingests **REST** clickstream into **`web_analytics_raw`**; dbt adds **`stg_web_analytics`** and **`int_web_analytics_with_customers`**; **source freshness** (warn **12h**, error **24h** on `web_analytics_raw`) and custom SQL tests guard load health. **dbt Cloud** runs production schedules and PR CI.

### Milestone 3 — Agent access & portfolio

**dbt MCP** in Docker (**SSE**, port **8000**, `DISABLE_REMOTE=true`), **agent-friendly YAML** docs, Python **MCP demo client** (`mcp/demo_client.py`), **`dbt/agent_access_reflection.md`**, and this **portfolio README** + architecture asset.

---

## Key metrics

Row counts were verified with **`dbt show --inline "select count(*) …"`** against **`source()`** / **`ref()`** on **2026-04-22**; the full **`dbt build`** + **`dbt test`** pass (**26 / 26**) was re-verified on **2026-04-22** in the same environment. Equivalent standalone SQL (adjust `USE DATABASE` if needed) is in **`scripts/portfolio_metrics.sql`**.

| Metric | Value | How |
|--------|------:|-----|
| Rows in **`RAW_EXT.orders_raw`** | **42,450** | `dbt show` on `source('real_time','orders_raw')` |
| Rows in **`RAW_EXT.order_details_raw`** | **163,805** | `dbt show` on `source('real_time','order_details_raw')` |
| Rows in **`RAW_EXT.chat_logs_raw`** | **580** | `dbt show` on `source('real_time','chat_logs_raw')` |
| Rows in **`RAW_EXT.web_analytics_raw`** | **150** | `dbt show` on `source('web_analytics','web_analytics_raw')` |
| Rows in **`old_mktg.sales_order_raw`** | **31,465** | `dbt show` on `source('ecom_source','sales_order_raw')` |
| Rows in **`adventure_prod_db.customer_prod_db`** | **19,119** | `dbt show` on `source('adventure_db','customer_prod_db')` |
| Rows in **`stg_adventure_db__customers`** | **19,119** | `dbt show` on `ref('stg_adventure_db__customers')` (after `dbt build`) |
| Rows in **`stg_real_time__chat_logs`** | **580** | `dbt show` on `ref('stg_real_time__chat_logs')` (after `dbt build`) |
| Rows in **`stg_ecom__sales_orders`** | **73,915** | `dbt show` on `ref('stg_ecom__sales_orders')` (after `dbt build`) |
| **`dbt test`** (local) | **26 / 26 passed** | `uv run dbt test` → `Done. PASS=26 ... TOTAL=26` (after `dbt build`) |
| `dbt build` wall time (local, full project) | **~15 s** | Single run, laptop + Snowflake; yours will vary |
| Generator batch size (orders) | **50** / **10s** interval | `compose.yml` → `ORDER_BATCH_SIZE`, `GENERATION_INTERVAL_SEC` |
| **dbt** models | **18** | `dbt ls --resource-type model` (lines starting with `adventure.`) |
| **dbt** data tests | **26** | `dbt ls --resource-type test` (lines starting with `adventure`) |
| **dbt** source tables declared | **13** (across **5** `sources:` blocks) | `dbt/models-m1/staging/sources.yml` + `dbt/models-m2/staging/web_analytics/sources.yml` |
| Models listed via MCP `list` | **18** | `mcp/demo_client.py` output |
| Web analytics freshness SLA | **Warn 12h / error 24h** since event | `dbt/models-m2/staging/web_analytics/sources.yml` |

**Reproduce counts:** run the `SELECT` statements in **`scripts/portfolio_metrics.sql`** in Snowflake, or the matching `dbt show --inline` calls from **`dbt/`** with your `.env` loaded. **dbt Cloud** job history remains the source of truth for scheduled production runs.

---

## What I learned

Shipping “data for humans” is not the same as shipping **data for tools**: MCP made every vague join or unnamed base model show up immediately as friction, because there is no BI layer to paper over it. I also underestimated **operational coupling**—one wrong host-style environment variable stalled **SSE** for the MCP server, which mattered more than any single SQL refactor. Writing **grain + keys** in YAML felt slow until I watched **`compile`** output snap into place for **`stg_adventure_db__inventory`**. Finally, **freshness + row-count tests** are not busywork; they are how an automated consumer knows whether to answer a question at all.

---

## Future improvements

- **CDC or Debezium for Postgres:** Watermarks are fine at class scale; CDC would reduce latency and missed updates if `last_modified` were ever unreliable.
- **Object store landing (S3) + Snowpipe:** Cleaner separation for high-volume API archives than long-lived internal stages alone.
- **Auth in front of MCP:** For a real deployment, terminate TLS, add OAuth or mTLS, per-role tool allowlists, and query **audit** tables before exposing `compile` / `show` to broad teams.

---

## Technical decisions

See **[technical_decisions.md](technical_decisions.md)** for Snowflake vs alternatives, dbt rationale, Prefect + stage design, and MCP/SSE trade-offs (including why **`DISABLE_REMOTE=true`** and why not to misuse **`DBT_MCP_HOST`**).

---

## Course reference

Original milestone instructions (authoritative): [IS 566 final project instructions](https://github.com/byu-is-566/is-566-11-final-project-instuctions).

**Course doc numbering:** Some versions of the assignment list two different subsections as **“5.3”**. In this repository they map to: **(A)** Snowflake / README metrics and **`scripts/portfolio_metrics.sql`**, and **(B)** design rationale in **`technical_decisions.md`**.

**Templates vs deliverables:** Files under **`templates/`** keep instructional `[TODO]` placeholders on purpose. Graded / portfolio content lives in **`README.md`**, **`technical_decisions.md`**, **`dbt/agent_access_reflection.md`**, and **`screenshots/`**.

### Portfolio screenshot (Task 5)

After you **push** to GitHub, open the rendered README on github.com and save **`screenshots/m3_task5.png`** (first screen + architecture visible). *Not included here because you asked not to push from this environment.*
