# ParityForge — Judge Q&A Prep (16 Toughest Questions)

### 1. Is this just an LLM wrapper?
**No.** Parsing (`lxml` on `.dtsx` XML + `sqlglot` AST on T-SQL), PySpark DataFrame code generation, DuckDB baseline transpilation, 3-tier Parquet data generation, row/column diffing, and confidence scoring are all **100% deterministic Python**. Parsing and building are deterministic; the LLM layer is used only for edge-case proposals, rare unparseable expression gaps, and Fixer patches (always at `temperature=0`).

### 2. Was the repair generated live?
Let's be completely transparent: **in the offline Demo and Replay runs, the Fixer patches and edge-case proposals come from `authored-fixture` entries recorded in `cache/` (`model="parityforge-deterministic-seed"`), not a live external API call**, because no commercial API key was configured in this offline hackathon environment and the local Ollama daemon (`qwen2.5-coder:3b`) did not respond within timeout. Every cache file explicitly records its `provenance` (`"authored-fixture"` vs `"live-llm"`), and the exact same `core/llm.py` gateway executes live OpenAI, Gemini, or Ollama calls and tags them `"live-llm"` whenever a live key or running Ollama service is provided.

### 3. How do you know your tests are enough?
We never rely on random sampling alone. `verify/datagen.py` enforces **three complementary tiers**: (1) `baseline` from the real dataset profile, (2) `edge_cases` explicitly targeting every `step.business_rule` (NULL join keys, duplicate devices/keys, zero denominators, negative amounts, exact `>=` filter boundaries, `.5` rounding cases, integer-division traps, and SCD2 new/unchanged/changed/reverted/tie-break sequences), and (3) a `100,000`-row `scale` sanity check. Every edge case is tracked in `manifest.json` and scored in the Edge-Case Coverage Matrix.

### 4. What about real-world SSIS complexity (Script Tasks, Control Flow loops, Variables)?
Let's be transparent: ParityForge v1 targets **SSIS Data Flow tasks** (`OLE DB Source`, `Lookup`, `Merge Join`, `Conditional Split`, `Derived Column`, `Aggregate`, `SCD`, `OLE DB Destination`) paired with T-SQL logic. Complex Control Flow (`ForEach Loop`, `Script Component` C#/.NET binaries, dynamic package variables) is explicitly flagged as Phase 2 roadmap work—our parser detects unhandled components rather than silently dropping them.

### 5. How does ParityForge prove parity if the baseline runs on DuckDB instead of a live SSIS / SQL Server?
Great catch—and we state this limitation openly: in a local hackathon/sandbox environment without a licensed SQL Server + SSIS runtime, `core/builder.py` transpiles the legacy T-SQL AST into **DuckDB SQL** (`legacy_sql_by_target`), explicitly preserving T-SQL semantics like truncating integer division (`//`), `ISNULL -> COALESCE`, `DATEADD(SECOND, -1, ...)`, and `DATE_DIFF`. In production, `verify/runner.py` can swap `run_duckdb_baseline` for a live SQL Server / SSIS staging snapshot connector while keeping `differ.py`, `fixer.py`, and `report.py` identical.

### 6. What stops the LLM from hallucinating during parsing or fixing?
Four guardrails:
1. **`temperature = 0`** and strict Pydantic `json_schema` validation on every LLM call.
2. **Schema validation** in `verify/datagen.py` (`_validate_edge_proposal`) rejects any proposed column or table not present in `LineageGraph`.
3. **AST syntax gating** in `verify/fixer.py` (`ast.parse`) rejects syntactically invalid patches before Spark ever runs.
4. **Proof-of-execution gating**: the Fixer never trusts a patch unless PySpark executes cleanly in an isolated subprocess and `differ.py` reports `0` missing/extra rows and `0` column mismatches against the immutable legacy baseline.

### 7. Could the Fixer cheat by editing the legacy baseline to match the buggy PySpark?
**Impossible by construction.** `verify/fixer.py` receives and patches **only** `migration.pyspark_code` (`legacy_sql_by_target` is never mutated and DuckDB isn't even re-executed during fix iterations—PySpark outputs are compared against the already-captured legacy DuckDB results). Our test suite (`test_seeded_flaw_caught_and_repaired_in_replay_mode`) explicitly asserts byte-for-byte equality of `legacy_<target>.sql` before and after repair.

### 8. What happens on floating-point rounding or timestamp edge cases? We saw `pf_round` in `builder.py`.
During real testing on Pipeline A (`6,669` rows), `differ.py` actually caught a real **0.01 rounding divergence** on 29 rows (e.g. `17839.8 * 1.025 = 18285.795`): DuckDB rounds exact IEEE-754 binary floats (`18285.79`), whereas Spark SQL's `ROUND(DOUBLE, 2)` applies `BigDecimal.valueOf(double)` (`Double.toString`) first (`18285.80`). Surfacing that exact bug—and fixing it deterministically with `pf_round`—proved the value of running both engines at `tolerance=0.0`.

### 9. How does this scale to 10M+ rows or hundreds of packages?
Currently `verify/runner.py` collects Spark outputs into PyArrow via `df.collect()` to avoid Windows `winutils.exe` Hadoop write issues. That works cleanly up to ~100k rows (~18–25s on local Spark), which is why our scale tier is 100k rows. On a Linux/EMR/Databricks cluster, `runner.py` swaps `df.collect()` for distributed `df.write.parquet()` and partitioned anti-join diffing in Spark SQL, scaling horizontally to tens of millions of rows.

### 10. Data security: does any client data leak to OpenAI/Gemini?
**Zero raw rows ever leave the machine.** `core/parser.py` sends only SSIS XML metadata; `verify/datagen.py` sends only column schemas, `business_rule` strings, and aggregate min/max/null-rate stats; `verify/fixer.py` sends only generated PySpark code and mismatch examples from synthetic/test runs. Furthermore, `core/llm.py` supports local **Ollama** and completely offline **Replay** mode (`cache/`).

### 11. How is the 0–100 Confidence Score calculated? Is it arbitrary?
No, it is a deterministic weighted formula in `verify/report.py`:
- **50%** Baseline parity (`passed_baseline_targets / total_baseline_targets`)
- **30%** Edge-case pass rate (`passed_edge_cases / total_edge_cases`)
- **10%** Scale (`100k`-row) parity pass
- **10%** Fix efficiency (`10 * (max_iterations - iterations_used) / max_iterations` when all core tiers pass)
Clean migrations score **100.00**; a 1-iteration auto-repaired migration scores **98.00**; any failing baseline or edge case drops the score sharply.

### 12. What if the Fixer fails to converge within 5 iterations?
The loop halts cleanly at `iterations_used = 5`, sets `passed = False`, drops the iteration & parity score components, logs all 5 hypotheses/patches to `runs/<run_id>/events.jsonl`, and flags the exact remaining mismatch examples in the HTML/Markdown `ParityReport` for human review—never silently passing a broken pipeline.

### 13. What happens when a user uploads a custom `.dtsx` in the UI?
`app/streamlit_app.py` parses the uploaded `.dtsx` (and optional `queries.sql`) in an isolated temp directory using `core/parser.py`, immediately rendering the Stage 1 lineage DAG and Mermaid diagram with friendly error handling on malformed XML. Because custom schemas don't have pre-loaded local CSV tables, full DuckDB-vs-PySpark execution is scoped to the registered dataset pipelines (and cleanly explained in the UI).

### 14. What did you build from scratch vs. reuse?
- **Reused libraries:** `lxml` (XML parsing), `sqlglot` (SQL AST transpilation), `pydantic` (contracts), `pyspark` & `duckdb` (execution engines), `pyarrow` (Parquet I/O), `streamlit` (web shell), `pytest` (test runner).
- **Built from scratch:** `core/schema.py`, `core/llm.py` (3-mode SHA-256 cached gateway), `core/parser.py` (SSIS DAG + T-SQL CTE composer), `core/builder.py` (PySpark DataFrame compiler + DuckDB baseline generator), `verify/datagen.py`, `verify/runner.py`, `verify/differ.py`, `verify/fixer.py`, `verify/report.py` (scoring + HTML exporter), `verify/seeded_flaws.py`, `orchestrator.py`, `app/streamlit_app.py`, and all 3 legacy pipelines.

### 15. How does Techwave monetize ParityForge?
Three clear motions:
1. **Delivery Margin Accelerator:** Reduce parity QA and rework hours on fixed-price cloud data migration engagements (Snowflake, Databricks, Fabric).
2. **Pre-Sales / Assessment Wedge:** Run a 48-hour legacy estate diagnostic on prospect `.dtsx`/T-SQL exports and deliver interactive HTML Proof Certificates as a paid discovery offering.
3. **Licensed Migration Governance Platform:** Bundle ParityForge as a Techwave IP add-on for regulated BFSI/Healthcare clients requiring auditable migration sign-off trails.

### 16. Why should we pick ParityForge over the other hackathon teams?
Other teams will show an LLM turning SQL into PySpark and say *"trust us, it looks right."* We built a deterministic-first compiler that **actually executes both sides on 100k+ rows**, intentionally surfaces nasty legacy traps (`INT / INT`, `SCD2 -1s`, `LEFT` vs `INNER`, IEEE rounding), **catches and repairs seeded bugs live**, and hands the client an auditable, offline-reproducible **Proof Certificate**.
