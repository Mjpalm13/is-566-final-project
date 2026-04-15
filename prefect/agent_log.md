# Agent Interaction Log: Web Analytics Prefect Flow (Milestone 2)

> Document your experience building this feature with an AI agent. This log is a learning artifact, not a test. Be honest about what worked and what didn't.

---

## 1. Setup

**Agent tool used:** Cursor (AI coding agent)

**Why this tool?** Integrated with repo context and allowed fast iteration (read/edit/run in one place)

**Date:** 2026-04-14

**Total time spent:** ~6–8 hours (Prefect flow, Snowflake validation, dbt modeling/tests, dbt Cloud setup, debugging, and screenshots)

---

## 2. Initial Specification

_What did you give the agent to start with? Paste or summarize your initial prompt/instruction._

```
Build the Milestone 2 Prefect flow to ingest clickstream data from the Web Analytics REST API into Snowflake, following my PRD in prefect/prd.md and the API docs. Use Prefect 2 tasks/flows, handle retries/backoff for 429/timeouts, clean/validate/dedupe, stage files to RAW_EXT.WEB_ANALYTICS_STAGE, load to RAW_EXT.web_analytics_raw via COPY INTO, cleanup staged files after success, and persist watermark in a Prefect Variable.
```

**Did you share the PRD with the agent?** Yes — referenced `prefect/prd.md`

---

## 3. Iteration Log

_Document the key back-and-forth iterations. Capture the important turning points._

### Iteration 1: PRD drafted and refined

- **What I asked:** Draft PRD from template and API docs
- **What the agent produced:** Completed `prefect/prd.md`
- **What worked:** It gave me a strong starting structure and helped outline the full pipeline clearly
- **What didn’t work:** The PRD looked complete, but once I started building, I realized it was missing important details (cleaning rules, incremental logic, and file handling specifics)
- **What I changed:**
  - Added JSONL format decision
  - Clarified folder structure (`prefect/tasks/`)
  - Defined how the watermark should work using Prefect Variables

---

### Iteration 2: Flow implementation

- **What I asked:** Implement `prefect/flows/web_analytics_flow.py` and supporting tasks
- **What the agent produced:** A modular Prefect flow with API calls, retries, cleaning, JSONL staging, Snowflake load (`PUT` + `COPY INTO`), cleanup, and watermark updates

- **What worked:**  
  The structure was actually really solid and gave me a strong starting point!

- **What didn’t work:**  
  This is where most of the real issues showed up:
  - My local environment broke because `uv` pulled Python 3.14, which didn’t work with Snowflake/dbt
  - The flow failed immediately because I forgot to set `API_BASE_URL` locally, which slowed me down more than expected
  - dbt models threw warnings and errors due to YAML structure changes in newer versions
  - The initial Snowflake `COPY INTO` logic needed adjustments to fully match the stage setup

- **What I changed:**
  - Pinned Python to 3.11 so dependencies would work correctly
  - Fixed environment variables for local vs Docker runs
  - Updated dbt YAML configs to match the newer `config:` structure
  - Reviewed and corrected Snowflake staging and load logic

**Biggest realization:** The code looked “done,” but getting everything to actually run end-to-end required a lot of debugging and validation.

---

## 4. Final Result

**Did the agent-generated code work on first run?** No

**If no, what broke?**  
Not major logic errors, but a combination of environment and integration issues:

- Missing environment variables (`API_BASE_URL`)
- Python version mismatches
- dbt configuration warnings/errors
- Snowflake load details needing refinement

**Percentage of final code written by the agent vs. you:**

- Agent wrote: ~70%
- I wrote/modified: ~30%

**Key files the agent created or modified:**

- `prefect/flows/web_analytics_flow.py`: Flow orchestration
- `prefect/tasks/*`: API fetch, cleaning, staging, loading, watermark logic
- `prefect/Dockerfile`: Updated to include tasks
- `dbt/models-m2/**`: Sources, staging/intermediate models, tests
- `dbt/tests/*`: Freshness + validation tests

---

## 5. What I Learned

### What the agent was good at:

- Quickly generating full pipeline structure
- Translating a PRD into actual code files
- Saving time on boilerplate and setup

### What the agent struggled with:

- Snowflake-specific staging and `COPY INTO` details
- Environment setup (Python versions, local vs Docker differences)
- dbt configuration updates and deprecations

### What I would do differently next time:

- Test smaller components earlier instead of assuming the full pipeline would work together
- Define environment requirements (Python version, env variables) before generating code
- Be more specific in the PRD about exact Snowflake patterns and file formats

### Time comparison estimate:

- **With agent:** ~6–8 hours
- **Without agent:** ~10–14 hours
- **Net impact:** Faster setup and scaffolding, but still required significant debugging and validation

---

## 6. Reflection

Using the agent felt less like automatic coding and more like working with someone who can move really fast but doesn’t fully understand the system.

At first, I trusted the output more than I should have because it looked clean and complete. But once I started running everything, I realized that “looks right” and “actually works” are very different. Most of my time ended up going into debugging environment issues, fixing integration problems, and adjusting things the agent got slightly wrong.

One thing I learned is that the agent is really helpful for getting started, but you still need to understand what is happening at every step. When something broke, I couldn’t rely on the agent to fix it automatically. I had to go in and figure out what was actually wrong.

If I did this again, I would treat the agent output more like a draft instead of a final solution. I would also test each component earlier instead of trying to run everything end-to-end right away.

Overall, it made the process faster, but it did not remove the need for real problem solving. If anything, it made it more important to understand the system so I could catch mistakes. This project made it clear to me that using AI well is less about getting answers and more about knowing how to evaluate and fix them.
