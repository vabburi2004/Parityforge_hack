# ParityForge — One-Page Demo Cheat Sheet

## 5 Headline Numbers (Real Observed Outputs)
1. **3 / 3 Legacy Pipelines Migrated:** Multi-table Join (A), AML SCD Type 2 (B), Tiered Agg + Int-Division (C).
2. **100.00 / 100 Confidence Score** on all 3 clean runs (`0` mismatches across `edge_cases`, `baseline`, and `100k` `scale`).
3. **6,115 Mismatches Caught & Repaired in 1 Iteration (`98.00 / 100`)** on `demo_flaw_b` (SCD2 `effective_to` off-by-1s).
4. **185,757 Output Rows Diffed** across `demo_set` (`100k` scale runtime: DuckDB `1.91s–2.33s`, PySpark `18.40s–25.59s`).
5. **0 Raw Rows Sent to Any LLM** (`temperature=0`, `6` SHA-256 cached entries under `cache/`).

---

## Exact Demo Click Path (~65 Seconds)
1. Launch: `run_demo.bat` (or `.\.venv\Scripts\python.exe -m streamlit run app/streamlit_app.py`).
2. Sidebar: **Built-in Dataset Pipelines** &rarr; `pipeline_b_account_risk_scd2` &rarr; **Demo mode (60-75s paced replay)** &rarr; check **Demonstrate seeded-flaw auto-repair**.
3. Click **Run Migration & Proof**.
4. Narrate **Stage 1 (SVG Lineage)** &rarr; **Stage 2 (Tester catches 6,115 `effective_to` diffs &rarr; Fixer Iteration 1 patches `TIMESTAMPADD` &rarr; 0 mismatches)** &rarr; **Stage 3 (`PARITY ACHIEVED 98.00 / 100`)**.
5. Click **Export Self-Contained HTML Parity Report**, then click **Governance & Security** tab to show the Cache Provenance table.

---

## 5 Toughest Questions (2-Line Answers)
1. **Is this just an LLM wrapper?**  
   No. Parsing (`lxml`/`sqlglot`), PySpark/DuckDB codegen, 3-tier Parquet datagen, diffing, and scoring are 100% deterministic; the LLM layer is used only for edge-case proposals and Fixer patches.
2. **Was the repair generated live?**  
   In offline Demo/Replay mode, the `6` `cache/` entries are truthfully labelled `authored-fixture` (`parityforge-deterministic-seed`) because no API key was set and local Ollama did not respond; `core/llm.py` tags real model calls `live-llm` automatically when configured.
3. **How do you prove parity without a live SQL Server?**  
   We transpile legacy T-SQL to DuckDB (`legacy_sql_by_target`), preserving T-SQL integer division (`//`), `ISNULL`, and `DATEADD` semantics; in production `verify/runner.py` swaps in a live SQL Server snapshot connector.
4. **Could Fixer cheat by editing the baseline?**  
   No. `verify/fixer.py` patches only `pyspark_code` (`legacy_sql_by_target` is immutable and verified byte-for-byte in `pytest`).
5. **How does it handle custom `.dtsx` uploads?**  
   Uploaded `.dtsx` XML is parsed immediately into Stage 1 Lineage & Mermaid with friendly errors on invalid XML; end-to-end execution runs on registered dataset tables.

---

## 5 Known Limitations (Plain Language)
1. **DuckDB baseline, not live SSIS/SQL Server:** Compares PySpark against transpiled DuckDB SQL rather than a live Microsoft SQL Server instance.
2. **SSIS Data Flow focus:** Supports core Data Flow components (`OLE DB Source/Dest`, `Lookup`, `Merge Join`, `Conditional Split`, `Derived Column`, `Aggregate`, `SCD`), not Control Flow loops or C# Script Tasks.
3. **100k single-node collection:** PySpark collects outputs via `df.collect()` to bypass Windows `winutils.exe` write issues; 10M+ row scale requires Linux/Databricks distributed writes.
4. **Live LLM needs key or Ollama:** Without an API key or active Ollama service, uncached prompts in Live mode show a friendly error; Demo and Replay modes run 100% offline.
5. **Custom `.dtsx` upload:** Renders Stage 1 lineage and Mermaid only unless matching source tables are registered.
