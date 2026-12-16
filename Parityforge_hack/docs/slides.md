# ParityForge — 8-Slide Pitch Deck

---

## Slide 1: The Migration Trust Crisis
- Legacy SSIS (`.dtsx`) and T-SQL pipelines power core banking, telecom, and manufacturing workflows with undocumented business rules.
- Rewriting to PySpark is easy to start and painful to sign off: manual reconciliation stalls cutovers for months.
- Core thesis: *"We don't ask you to trust the migration. We prove it."*

> **Speaker Notes:** Open with the universal enterprise pain—a bank, a telecom, and a manufacturer all stuck on 15-year-old ETL that nobody dares turn off because nobody can prove the PySpark replacement produces identical rows.

---

## Slide 2: Why Existing Converters Fall Short
- Syntax-only transpilers miss semantic traps: T-SQL `INT / INT` truncation, `ISNULL` vs `COALESCE`, `DATEDIFF` arg order, and IEEE-754 `ROUND` drift.
- One wrong join type (`INNER` vs `LEFT`) or SCD Type 2 boundary (`-1s`) silently corrupts downstream regulatory and billing tables.
- No automated proof loop exists: engineers write ad-hoc row-count checks that miss value-level drift.

> **Speaker Notes:** Emphasize that syntactic conversion is only 30% of the work; the remaining 70% is semantic edge-case QA—which existing LLM wrappers and regex converters completely ignore.

---

## Slide 3: Introducing ParityForge
- **Deterministic-first compiler** (`lxml` + `sqlglot`) converts SSIS XML and T-SQL to clean, step-by-step PySpark DataFrame code and a DuckDB baseline.
- **3-tier automated proof harness** validates `baseline`, rule-derived `edge_cases`, and `100k`-row `scale` outputs with null-safe, order-insensitive diffs.
- **Autonomous Fixer loop** patches PySpark bugs from diff evidence (max 5 iterations) and scores parity `0–100`.

> **Speaker Notes:** Highlight our differentiation: LLMs are scoped strictly to semantic gaps and minimal patches at `temperature=0`, while ASTs and dual-engine execution do the heavy lifting.

---

## Slide 4: System Architecture
- **Parser & Builder (`core/`):** `package.dtsx` + `queries.sql` -> validated `LineageGraph` + Mermaid -> `MigrationResult` (`pyspark_code` + immutable `legacy_sql_by_target`).
- **Tester & Differ (`verify/`):** Parquet 3-tier generator -> isolated PySpark subprocess vs DuckDB baseline -> `DiffResult` (`missing_rows`, `extra_rows`, column examples).
- **Fixer & Governance (`verify/fixer.py`, `core/llm.py`):** Streams `AgentEvent`s to `runs/<run_id>/events.jsonl`; `Live`, `Ollama`, and offline SHA-256 `Replay` modes; zero raw rows sent to models.

> **Speaker Notes:** Walk left-to-right across the architecture: Understand -> Build -> Verify -> Repair -> Certify, noting that the legacy baseline is strictly immutable.

---

## Slide 5: Live Demo — Seeded-Flaw Auto-Repair
- **Stage 1 (Understand):** Inspect Pipeline B (`pipeline_b_account_risk_scd2`) lineage DAG and 5 timestamp-collision edge cases in `dataset-3`.
- **Stage 2 (Agents at Work):** Seeded SCD2 `effective_to` off-by-one bug triggers `6,115` mismatches -> Fixer Iteration 1 patches `TIMESTAMPADD(SECOND, -1, ...)` -> `0` mismatches.
- **Stage 3 (Proof):** Side-by-side DuckDB SQL vs PySpark, edge-case coverage heatmap, `98.00 / 100` score, and 1-click HTML certificate export.

> **Speaker Notes:** Run Demo Mode (~65s) on `demo_flaw_b`. Point directly to the `AgentEvent` Fixer card and the 1-click HTML export button.

---

## Slide 6: Real Verified Results
- **3 pipelines migrated end-to-end:** Multi-table join + NULLs (A), AML SCD Type 2 (B), and Tiered aggregation + integer-division trap (C).
- **100.00 / 100** confidence on all 3 clean runs (`0` fix iterations, `0` mismatches across `185,757` total verified output rows across the 4 curated runs including `100k` scale).
- **98.00 / 100** on seeded-flaw auto-repair (`demo_flaw_b`: `6,115` mismatches repaired in `1` iteration; scale runtime DuckDB `1.96s` vs PySpark `18.40s`); **28/28 `pytest` tests passing**.

> **Speaker Notes:** Remind judges every single number on this slide comes from actual executed runs logged in `docs/results.md` and `runs/`.

---

## Slide 7: Business Impact for Techwave Services
- **Migration Delivery:** Cuts manual reconciliation cycles and de-risks fixed-bid legacy modernization (editable estimate: ~24 engineer-hours saved per pipeline).
- **Pre-Sales Differentiation:** Run a prospect's `.dtsx` + T-SQL sample in a 15-minute workshop and hand them an HTML Parity Certificate instead of a slide promise.
- **Audit & Compliance:** Every cutover ships with deterministic `events.jsonl` logs, edge-case coverage matrices, and zero raw-data LLM exposure.

> **Speaker Notes:** Connect directly to Techwave's SI & data modernization practice—how ParityForge turns migration QA into a repeatable, branded accelerator.

---

## Slide 8: Roadmap to Production
- **Phase 1 (Current):** Local SSIS XML + T-SQL -> PySpark DataFrame + DuckDB baseline, 3-tier Parquet proof, Fixer loop, Streamlit UI + HTML export.
- **Phase 2:** Live SQL Server / SSIS catalog connector, multi-file Data Flow + Control Flow (`ForEach`, `Execute SQL`) orchestration, and Unity Catalog / Delta Lake targets.
- **Phase 3:** Enterprise CI/CD GitHub Actions gate (`parityforge verify --min-score 95`) and custom customer UDF plugin registry.

> **Speaker Notes:** Be candid about Phase 1 scope (DuckDB baseline vs live SSIS server) and show the clear, practical path to enterprise rollout.
