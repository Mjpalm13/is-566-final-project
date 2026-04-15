# IS 566 Final Project — Adventure Works Data Platform

This repository is my portfolio-ready data platform project for **IS 566**. The authoritative assignment instructions live in the course repo:

* [Final project instructions (always refresh for updates)](https://github.com/byu-is-566/is-566-11-final-project-instuctions)

## What this repo demonstrates (high level)

* **Multi-source ingestion** into Snowflake (`RAW_EXT`): PostgreSQL sales, MongoDB chat logs, and a **web analytics REST API**
* **Containerized processing** for Milestone 1 ETL and Milestone 2 Prefect orchestration
* **dbt transformations** with staging/intermediate models and **data quality** (tests + freshness)
* **dbt Cloud** for scheduled production builds and PR CI

## Architecture (Milestone 2)

```mermaid
flowchart LR
  PG["PostgreSQL<br/>Sales / Orders"] --> P["Python Processor<br/>Docker: processor"]
  MG["MongoDB<br/>Chat Logs"] --> P
  P --> RAW["Snowflake RAW_EXT<br/>orders_raw<br/>order_details_raw<br/>chat_logs_raw"]

  API["Web Analytics REST API<br/>Clickstream Events"] --> PF["Prefect Flow<br/>Docker: web-analytics-flow"]
  PF --> STAGE["Snowflake Internal Stage<br/>WEB_ANALYTICS_STAGE"]
  STAGE --> WA_RAW["Snowflake RAW_EXT<br/>web_analytics_raw"]

  RAW --> DBT["dbt Core<br/>models-m1 + models-m2"]
  WA_RAW --> DBT

  DBT --> STG["dbt staging<br/>stg_web_analytics"]
  STG --> INT["dbt intermediate<br/>int_web_analytics_with_customers"]

  DBC["dbt Cloud<br/>Scheduled build and PR CI"] --> DBT
```

## Repository map

* `processor/`: Milestone 1 Python ETL service
* `prefect/`: Milestone 2 Prefect project (flow + Snowflake DDL helper)
* `dbt/`: dbt project (models split across `models-m1/` and `models-m2/`)
* `templates/m2/`: Milestone 2 templates (PRD template, dbt Cloud guide, SQL snippets)
* `screenshots/`: Evidence screenshots for milestones/tasks

## Milestone 1 (baseline)

Milestone 1 established the foundation:

* Extract from **PostgreSQL** + **MongoDB**
* Load into Snowflake **raw** tables in `RAW_EXT`
* Model in dbt under `dbt/models-m1/`

### Run locally (Docker Compose)

1. Copy `.env.sample` → `.env` / `.env.docker` (pick one workflow and keep secrets out of git)
2. Fill in Snowflake credentials
3. Start services (example):

```bash
docker compose up --build -d mongo postgres generator processor
```

**Credit safety tip:** keep `PROCESSOR_INTERVAL_SEC=0` while iterating so the processor doesn’t wake Snowflake on a timer.

---

## Milestone 2 (web analytics + quality + dbt Cloud)

### What I built and why

Adventure Works already had operational sales/support data modeled in dbt, but lacked **pre-purchase browsing behavior**. Milestone 2 adds:

* A **REST clickstream API** as a third source
* A **Prefect-orchestrated** ingestion pipeline: API → clean/validate → Snowflake stage → `COPY INTO` → cleanup
* dbt models for **`stg_web_analytics`** and **`int_web_analytics_with_customers`**
* **Data quality checks** across sources and models
* **dbt Cloud** for scheduled builds and CI/CD

---

### The three data sources

This data platform integrates three different sources:

* **PostgreSQL** – sales and order data
* **MongoDB** – customer chat logs
* **Web Analytics REST API** – clickstream browsing events

These sources allow analysis across the full customer journey, from browsing behavior to purchases and support interactions.

---

### Milestone 2 pipeline additions

Milestone 2 added the following components:

* **REST API ingestion** for clickstream events
* **Prefect orchestration** for scheduling, retries, and logging
* **Snowflake internal stage + raw table** for web analytics data
* **dbt staging model:** `stg_web_analytics`
* **dbt intermediate model:** `int_web_analytics_with_customers`
* **dbt Cloud integration** for scheduled builds and pull request CI

---

### Data quality strategy

To ensure reliable data, I implemented multiple layers of data quality checks:

* **dbt generic tests**

  * `not_null` on key fields (customer_id, session_id, event_timestamp)
  * `accepted_values` on event types
  * `relationships` to validate joins with customer data

* **Source freshness checks**

  * Configured on `web_analytics_raw` using `event_timestamp`
  * Warns if data is older than 12 hours and errors after 24 hours

* **Custom SQL tests**

  * Minimum row count test to catch empty loads
  * Freshness validation test to ensure recent data

* **Prefect logging + retries**

  * Handles API timeouts, 429 rate limits, and transient failures
  * Logs record counts at each stage of the pipeline

---

### Key artifacts

* PRD (spec): `prefect/prd.md`
* Snowflake DDL helper: `prefect/snowflake_objects.sql`
* Agent-assisted development log: `prefect/agent_log.md`

---

### New / important environment variables

Documented in `.env.sample`:

* `API_BASE_URL`
* `PREFECT_API_URL` (inside Docker: `http://prefect-server:4200/api`)
* `FLOW_SCHEDULE_MINUTES`

---

### Run Prefect services (when testing)

Uncomment the Milestone 2 services in `compose.yml`, then:

```bash
docker compose up --build -d prefect-server prefect-worker web-analytics-flow
```

Stop services when finished:

```bash
docker compose down
```

---

### dbt (local)

From `dbt/`:

```bash
dbt build --select stg_web_analytics int_web_analytics_with_customers
dbt source freshness
dbt test
```

---

### dbt Cloud

Follow `templates/m2/dbt_cloud_setup.md` for setup.

**Important:** set the project subdirectory to `dbt` (no trailing slash).

---

## Agent-assisted development (honest summary)

I used an AI coding agent (Cursor) to help scaffold the Prefect flow and supporting components. While it accelerated initial development, I still had to debug environment issues, adjust Snowflake loading logic, and fix dbt configuration issues.

The full reflection of what worked, what didn’t, and what I would do differently is documented here:

* `prefect/agent_log.md`

---

## Notes on secrets

* `.env` is gitignored — keep credentials local
* Never commit secrets; `.env.sample` only contains variable names and placeholders

---

## Final note

At this point, the platform ingests from three sources, orchestrates pipelines with Prefect, validates data with dbt tests and freshness checks, and deploys transformations through dbt Cloud. This reflects a simplified but realistic production-style data platform.

