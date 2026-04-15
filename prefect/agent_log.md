# Agent Interaction Log: Web Analytics Prefect Flow (Milestone 2)

> Document your experience building this feature with an AI agent. This log is a learning artifact, not a test. Be honest about what worked and what didn't.

---

## 1. Setup

**Agent tool used:** Cursor (AI coding agent)

**Why this tool?** Integrated with repo context, fast iteration (read/edit/run in one place)

**Date:** 2026-04-14

**Total time spent:** [Fill in]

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
- **What the agent produced:** [Fill in]
- **What worked:** [Fill in]
- **What didn't work:** [Fill in]
- **What I changed:** [Fill in]

---

## 4. Final Result

**Did the agent-generated code work on first run?** [Yes/No]

**If no, what broke?** [Fill in]

**Percentage of final code written by the agent vs. you:**
- Agent wrote: [X]%
- I wrote/modified: [X]%

**Key files the agent created or modified:**
- `prefect/flows/web_analytics_flow.py`: [Fill in]
- `prefect/tasks/...`: [Fill in]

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
- **With agent:** [X hours]
- **Without agent (estimate):** [X hours]
- **Net impact:** [Fill in]

---

## 6. Reflection

[Your reflection here]

