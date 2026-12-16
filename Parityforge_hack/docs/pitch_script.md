# ParityForge — 3-Minute Pitch Script

> **Target Duration:** 3 minutes (~390–420 words spoken at a calm, authoritative pace)  
> **Core Tagline:** *"We don't ask you to trust the migration. We prove it."*

---

### [0:00 – 0:30] The Story Hook
"Imagine a bank, a telecom operator, and a manufacturer walking into your steering committee. Every single one of them is running 15-year-old SSIS packages and T-SQL stored procedures that nobody on the current team wrote. They want to move to PySpark. They buy a code converter, it spits out 500 lines of Spark code in ten seconds—and then migration stalls for six months. Why? Because nobody can prove the new system matches the old one."

**[PAUSE — 2 seconds, make eye contact]**

---

### [0:30 – 1:05] The Problem
"Legacy ETL breaks quietly. An `INNER JOIN` drops 200 customers who have zero devices. A T-SQL integer division silently truncates `33.33` to `33`, while Spark promotes it to float. A Slowly Changing Dimension Type 2 ends one second late and creates overlapping effective dates. Traditional code converters translate syntax—they don't prove semantics. So senior engineers burn weeks writing manual reconciliation scripts."

---

### [1:05 – 1:30] The Reveal
"Meet **ParityForge**. We don't ask you to trust the migration. We prove it.  
ParityForge is a deterministic-first multi-agent compiler and verification engine. It parses SSIS `.dtsx` XML with `lxml` and T-SQL with `sqlglot`—using LLMs at `temperature=0` only for genuine gaps—generates local PySpark DataFrame code, executes it side-by-side against a DuckDB legacy baseline across three data tiers, automatically repairs mismatches, and issues a client-ready Proof Certificate."

**[PAUSE — 1.5 seconds, gesture to screen]**

---

### [1:30 – 2:30] Live Demo Beats
- **[1:30 – 1:45] Stage 1 — Understand:**  
  "Here in Stage 1, ParityForge parses our AML Account Risk SCD Type 2 pipeline from `dataset-3`—12,000 transfers—rendering the full lineage DAG and surfacing our dataset traps, like 5 exact timestamp collisions."
- **[1:45 – 2:10] Stage 2 — Agents at Work (Seeded Flaw):**  
  "Now watch Stage 2 with a realistic seeded bug—an off-by-one second on `effective_to`. Parser and Builder finish, Tester runs DuckDB against local PySpark, and immediately catches **6,115 `effective_to` mismatches** across edge cases and baseline. The Fixer agent inspects only the diff examples and failing step, patches `TIMESTAMPADD(SECOND, -1, ...)`, re-runs Spark, and hits **zero mismatches** in **1 iteration**—without ever touching the legacy baseline."
- **[2:10 – 2:30] Stage 3 — Proof & Governance:**  
  "In Stage 3, we inspect side-by-side SQL and PySpark, our edge-case coverage heatmap—including SCD2 reverted keys, unchanged state collapses, and 100,000-row scale parity in under 19 seconds—ending with a **98.00 / 100** Confidence Score and one-click HTML Proof Report export."

---

### [2:30 – 3:00] Impact & Close
"Across all three financial pipelines built on real synthetic transaction ledgers—multi-table joins, SCD Type 2, and tiered aggregations—ParityForge verified over **185,000 output rows** across its curated benchmark runs, achieved **100 / 100** on clean runs and **98 / 100** after 1-iteration auto-repair. Parsing and building are deterministic; the LLM layer is used only for edge-case proposals and Fixer patches, with **zero raw data ever sent to any model**.  
For delivery teams, that turns a risky black-box rewrite into an auditable contract."

**[PAUSE — 2 seconds]**

"We don't ask you to trust the migration. We prove it."
