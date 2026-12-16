# ParityForge

> **"We don't ask you to trust the migration. We prove it."**

ParityForge is a deterministic-first multi-agent compiler and proof engine that migrates legacy SSIS (`.dtsx` XML) and T-SQL ETL pipelines to PySpark and proves output parity against a DuckDB legacy baseline.

## 5-Line Quickstart

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m pytest -v
.\.venv\Scripts\python.exe orchestrator.py --pipeline pipeline_b_account_risk_scd2 --mode replay --seeded-flaw
.\.venv\Scripts\python.exe -m streamlit run app/streamlit_app.py
```

Or use `Makefile`: `make setup`, `make demo`, `make test`, `make report`.

## Architecture Diagram

```mermaid
flowchart LR
    subgraph Legacy["Legacy ETL Inputs"]
        DTSX["package.dtsx (SSIS XML)"]
        TSQL["queries.sql (T-SQL)"]
        DATA["datasets/*.csv (Synthetic)"]
    end
    subgraph Core["Deterministic-First Compiler"]
        PARSER["core/parser.py\n(lxml + sqlglot -> LineageGraph)"]
        BUILDER["core/builder.py\n(PySpark DataFrame + DuckDB SQL)"]
        LLM["core/llm.py\n(Live / Ollama / Replay, temp=0)"]
    end
    subgraph Verify["Proof & Auto-Repair Engine"]
        DATAGEN["verify/datagen.py\n(Baseline / Edge / 100k Scale Parquet)"]
        RUNNER["verify/runner.py\n(DuckDB vs Isolated PySpark)"]
        DIFFER["verify/differ.py\n(Null-safe Order-insensitive DiffResult)"]
        FIXER["verify/fixer.py\n(<=5 Patch Iterations on PySpark Only)"]
        REPORT["verify/report.py\n(0-100 Score + HTML/MD Proof)"]
    end
    UI["app/streamlit_app.py\n(Understand -> Agents -> Proof + Demo Mode)"]

    DTSX --> PARSER
    TSQL --> PARSER
    PARSER --> BUILDER
    LLM -. "gaps & patches only" .-> PARSER
    LLM -.-> DATAGEN
    LLM -.-> FIXER
    DATA --> DATAGEN
    BUILDER --> RUNNER
    DATAGEN --> RUNNER
    RUNNER --> DIFFER
    DIFFER -- "mismatch" --> FIXER
    FIXER -- "patched PySpark" --> RUNNER
    DIFFER -- "parity" --> REPORT
    REPORT --> UI
```

## Presentation & Demo Docs

- **3-Minute Pitch Script:** [docs/pitch_script.md](file:///c:/Users/Surya/OneDrive/Desktop/Parityforge_hack/docs/pitch_script.md)
- **Live Demo Runbook:** [docs/demo_runbook.md](file:///c:/Users/Surya/OneDrive/Desktop/Parityforge_hack/docs/demo_runbook.md)
- **8-Slide Deck:** [docs/slides.md](file:///c:/Users/Surya/OneDrive/Desktop/Parityforge_hack/docs/slides.md)
- **Judge Q&A Prep (15 Questions):** [docs/qa_prep.md](file:///c:/Users/Surya/OneDrive/Desktop/Parityforge_hack/docs/qa_prep.md)
- **Submission & Compliance Notes:** [docs/submission_notes.md](file:///c:/Users/Surya/OneDrive/Desktop/Parityforge_hack/docs/submission_notes.md)
- **Observed Benchmark Results:** [docs/results.md](file:///c:/Users/Surya/OneDrive/Desktop/Parityforge_hack/docs/results.md)
- **Dataset Audit:** [docs/dataset_audit.md](file:///c:/Users/Surya/OneDrive/Desktop/Parityforge_hack/docs/dataset_audit.md)
- **Architecture Spec:** [PROJECT_SPEC.md](file:///c:/Users/Surya/OneDrive/Desktop/Parityforge_hack/PROJECT_SPEC.md)

## Part 1 usage

```powershell
# Parse all 3 pipelines into LineageGraph JSON + Mermaid
.\.venv\Scripts\python.exe -m core.parser --all

# Generate PySpark DataFrame code + DuckDB baseline SQL
.\.venv\Scripts\python.exe -m core.builder --all

# Export self-contained HTML Parity Reports for all demo runs
.\.venv\Scripts\python.exe -m verify.report --all-demos
```

# ParityForge
 
**We don't ask you to trust the migration. We prove it.**
 
ParityForge is a multi-agent accelerator that migrates legacy ETL pipelines (SSIS `.dtsx` + T-SQL) to PySpark and **proves the migrated pipeline produces identical output**. It was built by Team Coding Crews for the Nalora Forge AI Hackathon 2026.
 
## The problem
AI tools can convert legacy ETL code, but nobody can prove the new pipeline behaves the same. NULL handling, rounding, date logic and SCD2 history differ silently, so teams spend weeks testing by hand and errors still reach finance, risk and fraud reports.
 
## What it does
1. **Parser agent:** reads the `.dtsx` XML (lxml) and T-SQL (sqlglot) into a validated lineage graph (JSON).
2. **Builder agent:** generates commented PySpark, plus the legacy logic as DuckDB SQL (the baseline).
3. **Tester agent:** builds baseline, edge-case and 100k-row scale data, runs both versions and diffs every row and column.
4. **Fixer agent:** on a mismatch, proposes a minimal patch to the migrated code, re-tests, and repeats (max 5 iterations).
5. **Parity Report:** per-table diffs, an edge-case coverage matrix and a confidence score (0-100), exportable as self-contained HTML.
 
Deterministic first, AI only where needed: parsing, conversion and comparison are rule-based; AI assists with gaps, edge-case ideas and repair proposals.
 
## Verified results (our tested runs, synthetic edge cases on public datasets)
- 3 pipelines (fraud enrichment, account-risk SCD2, merchant-tier aggregation)
- 22 edge cases, 12 test tiers, 185,757 output rows diffed
- Clean runs scored 100/100
- Seeded-flaw run: 6,115 mismatches caught and repaired in 1 iteration, score 98/100
- Estimated 72 engineer-hours saved on 3 pipelines (3 x 24 hrs assumption, an estimate)
 
## Tech stack
Python 3.11, lxml, sqlglot, Pydantic, DuckDB, PySpark, PyArrow, Streamlit, pytest.
 
## Quickstart (Windows)
```
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
python preflight.py --demo-only
python -m streamlit run app/streamlit_app.py
```
Choose a built-in pipeline, select **Demo mode**, and click **Run Migration & Proof**. Or double-click `run_demo.bat`.
 
## Honest limitations
- The baseline is the legacy logic executed on DuckDB, not a live SQL Server/SSIS runtime.
- Demo mode replays a recorded run; the Fixer patches in the cache are recorded fixtures (see the Governance tab for provenance).
- Custom `.dtsx` uploads show lineage; full proof runs on the registered pipelines in this version.
 
## Data and compliance
Public datasets and synthetic edge cases only. No customer or company data. Only schema and aggregate statistics are ever sent to a model, never raw rows.
 
## Roadmap
Live SQL Server baseline, more SSIS components, distributed diffing on Spark/Databricks, live approved-model repairs.
 
## Team
Team Coding Crews: Surya, Sathwik, Mukesh.