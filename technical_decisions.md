# Technical Decisions

> Key architectural choices for the Adventure Works data platform. Each entry states what we picked, what we rejected, trade-offs, and why it fit this project.

---

## Decision 1: Snowflake as the analytical warehouse

**Context:** We needed one place to land batch CSV/JSON from the Python processor, store API-driven clickstream files, and serve curated tables to dbt while keeping classroom-scale costs manageable.

**Decision:** Use **Snowflake** as the primary warehouse with `RAW_EXT` for landed files and `ANALYTICS` for transformed models.

**Alternatives considered:**
- **BigQuery:** Excellent for analytics and pricing simplicity; rejected for this course track because the assignment and classroom materials standardized on Snowflake SQL/dbt-snowflake patterns.
- **PostgreSQL as warehouse:** Lower moving parts; rejected because we already use Postgres as an *operational* source and wanted separation of workloads, larger analytic scans, and native stage + `COPY INTO` ergonomics for JSON chat payloads.

**Trade-offs:**
- **Pros:** Clear separation of compute and storage (warehouse can scale or suspend), native **VARIANT** / semi-structured handling for Mongo chat exports, mature **internal stage + `COPY INTO`** path for Prefect-delivered NDJSON.
- **Cons:** Credit discipline required; misconfigured warehouses or tight agent-driven query loops can burn spend quickly.

**Rationale:** Snowflake matches the project’s multi-format ingestion story and dbt Cloud integration while keeping the mental model “raw land → dbt curate → serve.” At larger scale we would revisit aggressive clustering, role-based cost governance, and potentially replicate critical tables to a second region.

---

## Decision 2: dbt for transformations (vs. hand-written orchestrated SQL only)

**Context:** Multiple staging and intermediate models need consistent tests, documentation, and lineage across Milestones 1–3.

**Decision:** Use **dbt Core** (with **dbt Cloud** for jobs/CI) as the transformation layer, split logically into `models-m1/` and `models-m2/`.

**Alternatives considered:**
- **Stored procedures only:** Centralized in Snowflake; rejected because version control, peer review, and column-level tests are weaker without a project-style repo workflow.
- **Spark / Databricks:** Powerful for huge batch; rejected as overkill for class-scale volumes and higher operational overhead.

**Trade-offs:**
- **Pros:** Declarative models, built-in **tests** and **freshness**, **lineage** for humans and MCP, PR-friendly YAML docs.
- **Cons:** Requires discipline keeping docs synced to nodes; multi-hop dependencies (e.g. `stg_ecom__sales_orders` from two base models) must be explained in prose, not only DAG edges.

**Rationale:** dbt is the smallest surface area that still looks like a modern analytics engineering practice and plugs directly into MCP for agent access.

---

## Decision 3: Prefect + Snowflake internal stage for the REST clickstream

**Context:** Milestone 2 adds a third source—a hosted **REST API**—with pagination, rate limits, and file-based landing before relational load.

**Decision:** Implement a **Prefect 2** flow (`web-analytics-flow` in Docker Compose) that fetches events, writes NDJSON to a **Snowflake internal stage**, runs **`COPY INTO`** to `RAW_EXT.web_analytics_raw`, and cleans the stage.

**Alternatives considered:**
- **Airflow:** Industry default at many firms; heavier to run locally for a course repo and more boilerplate for a single API pipeline.
- **Snowpipe auto-ingest from cloud storage:** Great for production; rejected because it introduces external object storage accounts and IAM wiring beyond project scope.

**Trade-offs:**
- **Pros:** Retries and structured logging in Prefect; stage + `COPY INTO` matches how we already land processor files; keeps API credentials inside the flow container.
- **Cons:** Another runtime to operate; schedule drift must be monitored alongside dbt **source freshness** tests.

**Rationale:** Prefect gives orchestration ergonomics without standing up a full Airflow stack; the stage pattern mirrors Milestone 1’s processor loads so the warehouse stays conceptually consistent.

---

## Decision 4: Local dbt MCP over SSE (Docker) with remote tooling disabled

**Context:** Milestone 3 requires an **MCP** surface so agents can list models, read metadata, compile SQL, and inspect lineage without pasting the whole repo into a chat window.

**Decision:** Ship **`dbt-mcp`** in **Docker Compose** on **`MCP_TRANSPORT=sse`** (port **8000**) with **`DISABLE_REMOTE=true`** so only local project tools register—avoiding dbt Cloud OAuth flows that blocked HTTP startup during development.

**Alternatives considered:**
- **stdio-only MCP from a laptop:** Simple for a solo dev; rejected for portfolio clarity because Compose reproduces the “service beside the warehouse” mental model and matches the assignment’s Docker story.
- **Leaving default platform/proxied tools enabled:** Would expose more capabilities but pulled in **OAuth** and stalled `/sse` when host-like env vars were mis-set.

**Trade-offs:**
- **Pros:** Reproducible demo for hiring managers; `compile` / `get_lineage_dev` align with how an agent would plan SQL safely.
- **Cons:** Another container to secure in real life; agents near production would still need RBAC, query audit, and spend caps—not solved by MCP alone.

**Rationale:** Local-first MCP proves the integration; production would add auth in front of SSE, secrets rotation, and strict tool allowlists. We explicitly **do not** set `DBT_MCP_HOST` to a bind address like `0.0.0.0` for Uvicorn—that value is interpreted as a **dbt Cloud host** in this stack and breaks SSE.
