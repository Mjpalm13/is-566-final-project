# Agent Data Access Reflection

> Now that you've set up the dbt MCP server and seen an AI agent interact with your data models, take some time to think critically about what this means for data engineering. This reflection should be thoughtful (500-800 words), not a checklist.

---

## 1. What Worked Well

Once MCP was stable, I could treat the project like a browsable catalog. **`list`** plus **`get_node_details_dev`** surfaced **FQNs** and manifest-backed fields without opening every SQL file. Where YAML actually attached to the node, **`stg_adventure_db__inventory`** and **`stg_adventure_db__products`** read as “one row per …” with **`product_id`** as the join key—exactly the kind of constraint an agent needs before writing joins. **`get_lineage_dev`** on inventory showed the **`adventure_db.inventory_prod_db`** source upstream and **`no_negative_inventory_amounts`** downstream, so tests and freshness became part of the story, not tribal knowledge. **`compile`** on **`stg_adventure_db__inventory`** returned concrete Snowflake SQL; that was the moment I trusted the loop: the agent’s question could be checked against what dbt would really run.

---

## 2. What Was Difficult or Confusing

I **expected `list` to carry short descriptions** (like `dbt docs`). It **only returned FQN lines**, so “all models with docs” looked empty until I chained **`get_node_details_dev`**—a few minutes of false confidence.

I also **expected `stg_ecom__sales_orders` to be self-explanatory** from the name alone. In the manifest it **depends on both `base_ecom__sales_orders` and `base_real_time__sales_orders` plus the `ship_method` seed**. Without prose saying which base wins for which metric or how real-time differs from batch e-com, an agent has to guess precedence from filenames. That is exactly the kind of “right-sounding wrong SQL” failure the rubric warns about.

The **sharpest break** was operational: a host variable I meant for the HTTP server was read as a **dbt Cloud / platform host**. **`/sse` hung with zero bytes** while logs showed OAuth-style startup. Fixing env wiring took real time—not “just run compose.”

---

## 3. Documentation Quality

**Before:** For **`stg_adventure_db__inventory`**, a thin label in YAML would have told a human “inventory staging” but not **grain** or **how to join to products**. An agent could still write `SELECT *` or join on the wrong key.

**After:** The model description states **one row per inventory record**, the **AdventureDB source**, and **join to `stg_adventure_db__products` on `product_id`**. Same pattern on **`int_sales_order_with_customers`** and **`int_web_analytics_with_customers`**: naming upstreams and intent so joins are not invented from folder names. For columns, calling out **`discount_amount`** on **`int_sales_order_line_items`** (null when no promotion) and loaded-at / freshness language on **`stg_web_analytics`** steers the agent away from bogus “sum discount across orders” stories and from silent use of stale events. Rewriting for the agent **forced** clearer text for me and for reviewers on the next PR.

---

## 4. Production Considerations

Governance cannot be “trust the LLM.” I would ship **read-only** roles, **warehouse limits**, **row/column masks** on **`stg_adventure_db__customers`** and web identifiers, and **allowlisted tools** so arbitrary **`show`** is not a data exfiltration valve. **Audit logs** of tool arguments and compiled SQL would be mandatory.

**Concrete risk:** “debug revenue” triggers a **tight `compile` + `show` loop** on a wide model—**Snowflake credits spike** before anyone notices, and **`show`** can **scan PII** the prompt never named. A second failure: **wrong grain** on **`stg_ecom__sales_orders`** because **two base models** lack documented precedence—**bad SQL lands in a spreadsheet**. Freshness on **`stg_web_analytics`** must surface so the agent answers “as of when?” honestly.

---

## 5. Business Use Cases

**Marketing** could ask how **`stg_ecom__email_campaigns`** ties to **`stg_ecom__sales_orders`** and **`stg_adventure_db__customers`** for segment conversion without waiting for a new Looker tile. **Ops** could combine **`stg_adventure_db__inventory`** with **`stg_adventure_db__products`** for stock questions with **`compile`** output attached to a ticket. **Product** could use **`int_web_analytics_with_customers`** for funnels by **`customer_id`**, with lineage back to **`stg_web_analytics`** so stakeholders see which staging logic applied.

---

## 6. The Bigger Picture

Agents do not replace pipelines; they **raise the price of vague modeling**. I used to think of docs as polish—nice for humans, optional if SQL ran. This milestone flipped that: if I would not explain **grain, keys, and precedence** to a new hire in one paragraph, I should not expect an agent to infer it. **Going forward**, I will default to “hire-handoff” descriptions on any model with **multiple parents or seeds** (like **`stg_ecom__sales_orders`**), and I will treat **tool + env configuration** as part of the product, not homework. The job is expanding into **curating safe, auditable access** to semantics, not only shipping tables.
