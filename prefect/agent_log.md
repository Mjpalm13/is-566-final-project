# Agent Interaction Log: Web Analytics Prefect Flow (Milestone 2)

> Document your experience building this feature with an AI agent. This log is a learning artifact, not a test. Be honest about what worked and what didn't.

---

## 1. Setup

**Agent tool used:** Cursor (AI coding agent)

**Why this tool?** Integrated with repo context, fast iteration (read/edit/run in one place)

**Date:** 2026-04-14

**Total time spent:** ~6–8 hours (spread across Prefect, Snowflake validation, dbt modeling/tests, dbt Cloud wiring, and screenshots)

---

## 2. Initial Specification

_What did you give the agent to start with? Paste or summarize your initial prompt/instruction._

```
Build the Milestone 2 Prefect flow to ingest clickstream data from the Web Analytics REST API into Snowflake, following my PRD in prefect/prd.md and the API docs. Use Prefect 2 tasks/flows, handle retries/backoff for 429/timeouts, clean/validate/dedupe, stage files to RAW_EXT.WEB_ANALYTICS_STAGE, load to RAW_EXT.web_analytics_raw via COPY INTO, cleanup staged files after success, and persist watermark in a Prefect Variable.
```

**Did you share the PRD with the agent?** Yes — referenced `prefect/prd.md`

---

## 3. Iteration Log

_Document the key back-and-forth iterations. You don't need to capture every message, but capture the important turning points._

### Iteration 1: PRD drafted and refined
- **What I asked:** Draft PRD from template and API docs
- **What the agent produced:** Completed `prefect/prd.md`
- **What worked:** Clear acceptance criteria + Snowflake stage/table mapping
- **What didn't work:** Needed extra sections for cleaning rules, folder locations, and incremental design
- **What I changed:** Added JSONL format, `prefect/tasks/` structure, and Prefect Variable watermark design

### Iteration 2: Flow implementation
- **What I asked:** Implement `prefect/flows/web_analytics_flow.py` + tasks modules per PRD
- **What the agent produced:** A modular Prefect 2 flow: API task w/ retries, cleaning/deduping, JSONL staging, Snowflake `PUT` + `COPY INTO`, stage cleanup, and watermark updates; Dockerfile updated to include `tasks/`.
- **What worked:** End-to-end structure matched the PRD; import checks passed; Docker-oriented env wiring (`API_BASE_URL`, Snowflake env vars) was consistent with Compose.
- **What didn't work:** Local toolchain friction showed up immediately: `uv` initially picked **Python 3.14** for tools/deps and `snowflake-connector-python` / `dbt` weren’t happy until Python was pinned to 3.11.x. Also, first local runs failed fast when `API_BASE_URL` wasn’t set — a good reminder that “works in Docker” and “works on laptop” are two different integration tests.
- **What I changed:** I reviewed the Snowflake SQL carefully (stage paths, `COPY INTO`, metadata filename), adjusted dbt freshness/tests based on real failures/warnings, and iterated on the exact dbt YAML structure as dbt 1.11 deprecations moved fields under `config:`.

---

## 4. Final Result

**Did the agent-generated code work on first run?** No

**If no, what broke?** Not “broken logic” so much as **environment + integration** issues: missing `API_BASE_URL` locally, Python/tooling version mismatches, and dbt YAML deprecations/warnings that needed cleanup before the project felt “polished”.

**Percentage of final code written by the agent vs. you:**
- Agent wrote: ~70%
- I wrote/modified: ~30%

**Key files the agent created or modified:**
- `prefect/flows/web_analytics_flow.py`: Prefect flow orchestration + run entrypoint
- `prefect/tasks/*`: API fetch, cleaning/JSONL, Snowflake stage/load/cleanup, watermark helper
- `prefect/Dockerfile`: copy `tasks/` into image
- `dbt/models-m2/**`: sources, staging + intermediate models, tests, freshness configuration
- `dbt/tests/*`: custom freshness + row-count smoke tests

---

## 5. What I Learned

### What the agent was good at:
- Generating Prefect task/flow scaffolding quickly
- Translating PRD acceptance criteria into concrete code structure

### What the agent struggled with:
- Snowflake-specific staging + `COPY INTO` syntax details
- Picking the simplest durable watermark mechanism without extra infrastructure

### What I would do differently next time:
- Provide a concrete example of the exact stage path + COPY pattern desired
- Decide CSV vs JSONL earlier (file format choice affects COPY implementation)

### Time comparison estimate:
- **With agent:** ~6–8 hours end-to-end (including validation + Cloud setup)
- **Without agent (estimate):** ~10–14 hours (more time spent on boilerplate + doc digging)
- **Net impact:** Faster scaffolding and fewer “blank page” moments; still required real engineering time for Snowflake/dbt edge cases and for validating behavior in real environments.

---

## 6. Reflection

Using an agent felt less like “auto-pilot coding” and more like **pairing with a very fast junior engineer**: great at structure and repetition, but still dependent on a tight spec and careful review. The biggest wins were speed on Prefect/dbt scaffolding; the biggest risks were **subtle environment and platform mismatches** (Python versions, dbt deprecation moves, Snowflake-specific load semantics). The process reinforced something I want to keep practicing: write the contract first (PRD + tests), then treat agent output as a draft to be verified with runnable checks.

