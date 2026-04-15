# Product Requirements Document: Web Analytics API Ingestion (Milestone 2)

---

## 1. Problem Statement

Adventure Works has strong visibility into sales (PostgreSQL) and support interactions (MongoDB) but lacks visibility into **pre-purchase browsing behavior**. Web analytics clickstream data currently exists only in a REST API, preventing analysts from connecting browsing funnels (views → clicks → add-to-cart → purchase) to downstream orders and revenue.

---

## 2. Desired Outcome

A **Prefect 2.0+ flow** (deployable in the existing `compose.yml` Milestone 2 services) that incrementally pulls clickstream events from the Web Analytics REST API, cleans, validates, and deduplicates the data, stages a file in a **Snowflake internal stage**, loads into `RAW_EXT.web_analytics_raw` via **`COPY INTO`**, cleans up staged files on success, and logs run-level metrics (fetched, cleaned, and loaded counts, along with min/max timestamps).

The loaded raw table will be configured as a **dbt source** for downstream staging and intermediate models (`stg_web_analytics` and `int_web_analytics`), with data quality tests and freshness checks handled in the dbt portion of the Milestone 2 pipeline.

---

## 3. Acceptance Criteria

- [ ] Flow calls `GET {API_BASE_URL}/analytics/clickstream` successfully from inside Docker Compose.
- [ ] Flow supports incremental extraction using the `since` query parameter (ISO 8601 UTC), using the **max event timestamp from the prior run** as the next run’s watermark.
- [ ] Flow handles **HTTP timeouts**, **transient 5xx**, and **rate limiting (429)** with retries and exponential backoff using Prefect task retries.
- [ ] Data cleaning enforces schema: correct type casting, required fields, null handling, and exact duplicate removal.
- [ ] Cleaned data is written as **newline-delimited JSON (JSONL)** and uploaded to `RAW_EXT.WEB_ANALYTICS_STAGE`.
- [ ] Flow executes a Snowflake `COPY INTO RAW_EXT.web_analytics_raw` load from the internal stage.
- [ ] After a successful `COPY INTO`, staged files are removed from `RAW_EXT.WEB_ANALYTICS_STAGE`.
- [ ] Flow logs summary statistics: **records fetched**, **records after cleaning**, **records loaded**, and **watermark used/updated**.
- [ ] “Records loaded” reflects rows successfully inserted into Snowflake based on `COPY INTO` results.
- [ ] Flow runs end-to-end without manual steps beyond: (a) setting `.env` variables and (b) running `prefect/snowflake_objects.sql` once to create the stage/table.

---

## 4. Technical Constraints

- **Orchestration framework:** Prefect 2.x (tasks + flow; use Prefect retries and backoff)
- **Runtime environment:** Docker Compose (Milestone 2 services in `compose.yml`), using `.env` via `env_file`
- **API base URL:** `API_BASE_URL` environment variable
- **Prefect API URL (in-container):** `PREFECT_API_URL=http://prefect-server:4200/api`
- **Snowflake connectivity:** credentials via environment variables in `.env`
- **Loading pattern:** upload to **internal stage** `RAW_EXT.WEB_ANALYTICS_STAGE`, then `COPY INTO RAW_EXT.web_analytics_raw`
- **Observability:** structured logging from tasks; emit counts and watermark information
- **No silent data loss:** invalid records must be dropped and counted, with reasons logged
- **Scheduling:** use `FLOW_SCHEDULE_MINUTES` env var as the intended run interval (default 15)

---

## 4.1 Implementation Location

The Prefect flow and related components will be implemented within the existing project structure:

- `prefect/flows/web_analytics_flow.py` for the main Prefect flow  
- `prefect/tasks/` for extraction, cleaning, staging, and load tasks  
- `prefect/snowflake_objects.sql` for stage and table creation  
- `.env` for API base URL, Snowflake credentials, and scheduling configuration  
- `compose.yml` for running the flow within the existing Docker Compose environment  

The resulting Snowflake table (`RAW_EXT.web_analytics_raw`) will be used as a dbt source for downstream models in Milestone 2.

---

## 5. Data Schema

### API Response Schema (Expected)

Source: `GET /analytics/clickstream` (optionally `?since=<ISO8601 UTC>`)

| Field | Type | Description | Nullable? |
|-------|------|-------------|-----------|
| `customer_id` | integer | Adventure Works customer ID | No |
| `product_id` | integer | Adventure Works product ID | No |
| `session_id` | string | Session identifier (`sess_...`) | No |
| `page_url` | string | Page URL | May be null in practice, so handled defensively |
| `event_type` | string | `page_view`, `click`, `add_to_cart`, `purchase` | Treat as nullable defensively |
| `timestamp` | string | ISO 8601 UTC datetime with `Z` suffix | No |

Notes:
- If `since` is omitted, API returns approximately the last 60 minutes of data.
- Event volume is approximately ~50 events per hour.

### Target Table Schema (Snowflake)

**Internal stage**
- `RAW_EXT.WEB_ANALYTICS_STAGE`

**Raw table**
- `RAW_EXT.web_analytics_raw`

| Column | Type | Source |
|--------|------|--------|
| `customer_id` | INT | `customer_id` |
| `product_id` | INT | `product_id` |
| `session_id` | VARCHAR(255) | `session_id` |
| `page_url` | VARCHAR(1000) | `page_url` |
| `event_type` | VARCHAR(50) | `event_type` |
| `event_timestamp` | TIMESTAMP_NTZ | parsed from API `timestamp` |
| `_loaded_at` | TIMESTAMP_NTZ | default `CURRENT_TIMESTAMP()` |
| `_file_name` | VARCHAR(255) | derived from staged file |

---

## 6. Data Cleaning Rules

- Drop records if required fields are missing (`customer_id`, `product_id`, `session_id`, `timestamp`)
- Drop records with invalid timestamps or failed type casting
- Drop records with invalid `event_type` values
- Treat `page_url` as nullable if missing
- Remove exact duplicates using a composite key:
  (`customer_id`, `product_id`, `session_id`, `event_type`, `timestamp`, `page_url`)
- Log counts of all dropped or corrected records

---

## 7. Testing Requirements

- [ ] **Unit:** API returns empty list → flow succeeds with 0 records
- [ ] **Unit:** Timestamp parsing handles valid ISO 8601; invalid values are dropped
- [ ] **Unit:** Deduplication removes exact duplicates
- [ ] **Unit:** Retry logic triggers on 429/5xx/timeouts with backoff
- [ ] **Integration (Docker):** Flow reaches API and Snowflake using `.env`
- [ ] **Integration (Snowflake):** Row counts increase appropriately and timestamps populate
- [ ] **Integration:** Stage cleanup only occurs after successful load

---

## 8. Out of Scope

- Building dbt models/tests/freshness checks (handled separately)
- Dashboards or Snowsight artifacts
- External state stores (e.g., Redis)
- Modifying Milestone 1 services unless required

---

## 9. Assumptions

- API returns a JSON array of events (no pagination)
- Incremental extraction is handled via the `since` parameter
- Timestamps are UTC and stored as `TIMESTAMP_NTZ`
- Duplicate events may occur across overlapping windows and must be removed
- The API behavior and schema are based on the provided documentation and testing of the `/analytics/clickstream` endpoint.

---

## 10. Incremental Processing Design

Incremental watermark state will be stored in a **Prefect Variable**.

- Each successful run updates the watermark using the **maximum event timestamp loaded**
- The next run uses this value as the `since` parameter
- This allows the flow to run continuously without reprocessing old data while keeping the design simple and reliable