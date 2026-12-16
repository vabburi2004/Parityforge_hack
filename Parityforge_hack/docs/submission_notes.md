# ParityForge — Hackathon Submission Notes & Compliance Checklist

## 1. Compliance Checklist

| Compliance Rule | Verification | Status |
|---|---|---|
| **Synthetic or public data only** | All 8 CSVs across `datasets/dataset-1`, `dataset-2`, `dataset-3` audited in `docs/dataset_audit.md`; zero real PII, names, emails, or real companies. | **PASS** |
| **No Techwave proprietary assets** | All code, 3 legacy pipelines, specs, and presentation materials were created cleanly in this workspace with zero client/internal Techwave code or data. | **PASS** |
| **Approved local/open tools only** | Python 3.11.9, Pydantic, lxml, sqlglot, PySpark 4.3.0, DuckDB 2.0.1, PyArrow 26.0.1, Streamlit 1.68.0, pytest 9.2.0, Eclipse Temurin JDK 17. | **PASS** |
| **Zero raw data sent to LLMs** | Prompts in `core/parser.py`, `verify/datagen.py`, and `verify/fixer.py` pass schemas, business rules, aggregate statistics, and diff summaries only. | **PASS** |
| **Deterministic LLM & offline replay** | `core/llm.py` enforces `temperature=0` and SHA-256 prompt caching under `cache/`; Demo & Replay modes execute with zero network calls. | **PASS** |

---

## 2. Submission Summary

### What Was Built
**ParityForge** is a deterministic-first multi-agent ETL migration and verification platform that converts legacy SSIS (`.dtsx` XML) and T-SQL pipelines to PySpark DataFrame code and **proves** behavioral equivalence against a DuckDB legacy baseline:
- **Compiler (`core/`):** `schema.py`, `llm.py`, `parser.py`, `builder.py`
- **Verification & Auto-Repair Engine (`verify/`):** `datagen.py` (3-tier Parquet generator), `runner.py` (DuckDB + isolated PySpark subprocess runner), `differ.py` (order-insensitive, null-safe comparator), `fixer.py` (max 5-iteration minimal patch loop), `report.py` (0–100 confidence scorer + self-contained HTML export), `seeded_flaws.py`
- **Orchestrator & UI:** `orchestrator.py`, `app/events.py`, `app/streamlit_app.py` (dark theme, live 4-agent timeline, offline 65s Demo mode, HTML export, Governance tab)
- **Legacy Pipelines & Docs:** 3 realistic Financial Services SSIS + T-SQL pipelines (`pipeline_a_fraud_enrichment`, `pipeline_b_account_risk_scd2`, `pipeline_c_merchant_tier_agg`) plus `docs/dataset_audit.md`, `docs/results.md`, and full presentation pack.

### Tools & Stack Used
- **Language & Runtime:** Python 3.11.9, Eclipse Temurin JDK 17
- **Parsing & Transpilation:** `lxml`, `sqlglot`, `pydantic`
- **Execution & Storage:** `PySpark` (local mode), `DuckDB` CLI `v2.0.1`, `PyArrow` (Parquet)
- **LLM Gateway (`core/llm.py`):** Supports OpenAI-compatible, Google Gemini, local Ollama (`qwen2.5-coder:3b`), and offline SHA-256 `Replay` (`temperature=0`). For the pre-recorded demo cache (`6` entries in `cache/`), all entries are truthfully labelled `source="authored-fixture"` (`model="parityforge-deterministic-seed"`) because no external API key was set and local Ollama was unresponsive during release packaging; parsing and building are deterministic, and the LLM layer is used only for edge-case proposals and Fixer patches.
- **UI & Testing:** `Streamlit`, `pytest`

### Observed Success Metrics
- **Test Suite:** Verified via `make test` (all unit & integration checks) and `make smoke` (fast preflight + unit tests + Pipeline B replay + live-cache + HTML export + UI health check).
- **Clean Migrations:** `3 / 3` pipelines reached **100.00 / 100** confidence (`0` mismatches across `edge_cases`, `baseline`, and `100,000`-row `scale` tiers).
- **Seeded-Flaw Auto-Repair (`demo_flaw_b`):** Caught **6,115** `effective_to` mismatches (`39` edge + `6,076` baseline), repaired in **1 iteration** by Fixer, achieving **98.00 / 100** confidence (`1.96s` DuckDB vs `18.40s` PySpark at 100k scale).
