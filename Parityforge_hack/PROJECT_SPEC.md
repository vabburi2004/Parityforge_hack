# ParityForge — Project Specification (`PROJECT_SPEC.md`)

> **"We don't ask you to trust the migration. We prove it."**

`PROJECT_SPEC.md` is the single source of truth for ParityForge's architecture, data contracts, agent protocols, deterministic-first compiler pipeline, and verification boundaries.

---

## 1. Hard Rules & Engineering Constraints

1. **Synthetic / Public Data Only:** Never ingest client, company, or personal PII. Raw dataset rows must **never** be sent to any external LLM; only schema metadata and aggregate statistics may appear in LLM prompts.
2. **Runtime:** Python **3.11** (`.venv` pinned to Python 3.11.9) with local execution (`PySpark` `local[*]`, `DuckDB` in-memory/local).
3. **One-Command Execution:** Everything runs locally via a single command (`Makefile` / CLI entrypoint).
4. **LLM Determinism:** All LLM calls must use `temperature = 0`.
5. **Deterministic-First Compilation:** Parse SSIS `.dtsx` XML deterministically with `lxml`, and parse/transpile T-SQL deterministically with `sqlglot`. Invoke the LLM **only** for genuine semantic gaps (e.g., complex SSIS expression-language conversions, natural-language `business_rule` extraction, or unparseable dialect fragments).

---

## 2. Repository Layout

```text
Parityforge_hack/
├── PROJECT_SPEC.md              # Single source of truth (this file)
├── README.md                    # Setup, architecture, and Part 1 usage guide
├── Makefile                     # One-command install, test, parse, build, verify targets
├── requirements.txt             # Pinned Python 3.11 dependencies
├── orchestrator.py              # End-to-end multi-agent pipeline coordinator (Part 2+)
├── core/
│   ├── __init__.py
│   ├── schema.py                # Immutable Pydantic v2 data contracts
│   ├── llm.py                   # complete(system, user, json_schema=None) [Live/Ollama/Replay]
│   ├── parser.py                # SSIS .dtsx (lxml) + T-SQL (sqlglot) -> LineageGraph + Mermaid
│   └── builder.py               # LineageGraph -> PySpark DataFrame code + DuckDB baseline SQL
├── verify/                      # Verification harness (Part 2)
│   ├── __init__.py
│   ├── datagen.py               # Edge-case & synthetic parity test data generator
│   ├── runner.py                # Executes DuckDB legacy SQL & PySpark migrated code
│   ├── differ.py                # Row & column-level parity comparator -> DiffResult
│   ├── fixer.py                 # Automated repair loop on DiffResult mismatches
│   └── report.py                # Markdown/HTML parity proof certificate generator
├── app/                         # Live UI & event stream (Part 2)
│   ├── __init__.py
│   ├── events.py                # Event bus / JSONL reader-writer helpers
│   └── streamlit_app.py         # Interactive migration & parity proof dashboard
├── pipelines/                   # Legacy ETL inputs (one folder per pipeline)
│   ├── pipeline_a_fraud_enrichment/
│   │   ├── package.dtsx
│   │   ├── queries.sql
│   │   └── notes.md
│   ├── pipeline_b_account_risk_scd2/
│   │   ├── package.dtsx
│   │   ├── queries.sql
│   │   └── notes.md
│   └── pipeline_c_merchant_tier_agg/
│       ├── package.dtsx
│       ├── queries.sql
│       └── notes.md
├── datasets/                    # Synthetic input CSV datasets + data_dictionary.md
├── runs/                        # Per-run artifacts and events.jsonl (runs/<run_id>/events.jsonl)
├── cache/                       # Content-addressed LLM response cache keyed by prompt SHA-256
├── tests/                       # Pytest verification suite
└── docs/
    └── dataset_audit.md         # Dataset schema, quality profile, PII audit, pipeline mapping
```

---

## 3. Pydantic Data Contracts (`core/schema.py`)

Field names and contract names are **frozen** and must not be renamed in later phases:

### 3.1 `LineageGraph`
```python
class ColumnSchema(BaseModel):
    name: str
    type: str

class SourceNode(BaseModel):
    name: str
    table: str
    columns: list[ColumnSchema]

class StepNode(BaseModel):
    id: str
    type: Literal["join", "filter", "aggregate", "derive", "scd2", "union"]
    inputs: list[str]
    sql: str
    business_rule: str

class TargetNode(BaseModel):
    name: str
    from_step: str
    columns: list[str]

class LineageGraph(BaseModel):
    pipeline_id: str
    sources: list[SourceNode]
    steps: list[StepNode]
    targets: list[TargetNode]
```

### 3.2 `MigrationResult`
```python
class MigrationResult(BaseModel):
    pipeline_id: str
    pyspark_code: str
    legacy_sql_by_target: dict[str, str]
    assumptions: list[str]
```

### 3.3 `DiffResult`
```python
class ColumnMismatch(BaseModel):
    column: str
    count: int
    examples: list[dict[str, Any]]

class DiffResult(BaseModel):
    target: str
    row_count_legacy: int
    row_count_new: int
    missing_rows: int
    extra_rows: int
    column_mismatches: list[ColumnMismatch]
    passed: bool
```

### 3.4 `AgentEvent`
```python
class AgentEvent(BaseModel):
    ts: datetime
    agent: Literal["parser", "builder", "tester", "fixer", "system"]
    status: Literal["start", "progress", "success", "fail"]
    message: str
    payload: dict[str, Any] = Field(default_factory=dict)
```

---

## 4. Event Logging Protocol

- Every run gets a `run_id` (UUID or timestamp-prefixed identifier, e.g., `20261213T213000Z_<short_uuid>`).
- Every agent (`parser`, `builder`, `tester`, `fixer`, `system`) appends serialized `AgentEvent` JSON objects (one compact JSON object per line, newline-delimited) to:
  `runs/<run_id>/events.jsonl`
- `core/schema.py` / `app/events.py` provides a thread-safe helper to emit `AgentEvent` lines without corrupting JSONL framing.

---

## 5. LLM Gateway Specification (`core/llm.py`)

`core/llm.py` exposes:

```python
def complete(
    system: str,
    user: str,
    json_schema: dict[str, Any] | type[BaseModel] | None = None,
) -> str:
```

### Operating Modes (`PARITYFORGE_LLM_MODE`)
1. **`live`:** Calls an OpenAI-compatible or Gemini/Anthropic HTTP API using API key from environment variable (`PARITYFORGE_API_KEY` or `OPENAI_API_KEY` / `GEMINI_API_KEY`) with `temperature=0`. Every response is written to `cache/<sha256>.json`.
2. **`ollama`:** Calls a local Ollama server (`OLLAMA_HOST`, default `http://localhost:11434/api/chat`, model `OLLAMA_MODEL`, default `qwen2.5-coder:7b`) with `options: {"temperature": 0}` and optional structured JSON format. Every response is also recorded to `cache/<sha256>.json`.
3. **`replay`:** Reads cached responses from `cache/<sha256>.json` keyed by deterministic SHA-256 hash of `(system, user, json_schema)`. Never makes network calls. Raises a clear `CacheMissError` if an uncached prompt is requested in strict replay mode (or falls back cleanly when deterministic rules suffice).

### Cache Key Formula
`sha256(json.dumps({"system": system, "user": user, "json_schema": normalized_schema}, sort_keys=True))`

---

## 6. Compiler Architecture (Part 1)

### 6.1 Parser (`core/parser.py`)
- **Inputs:** A pipeline folder containing `package.dtsx` and `queries.sql`.
- **Deterministic Extraction:**
  - Uses `lxml.etree` to parse SSIS `DTS:Executable` / `pipeline` / `components` (`OLE DB Source`, `Derived Column`, `Lookup`, `Merge Join`, `Conditional Split`, `Aggregate`, `OLE DB Destination`), connections, inputs/outputs, and dataflow paths.
  - Uses `sqlglot` (`read="tsql"`) to parse CTEs, SELECT projections, JOINs, WHERE filters, GROUP BY aggregations, and window functions (`LEAD`, `LAG`, `ROW_NUMBER`) in `queries.sql`.
- **Gap Filling (LLM-assisted only when needed):**
  - Translates non-SQL SSIS expression syntax (`ISNULL(x) ? ... : ...`, `(DT_WSTR, 20)...`) or summarizes business rules when deterministic heuristics cannot produce a complete description.
- **Outputs:**
  - Validated `LineageGraph` instance (and JSON serialization).
  - Mermaid `flowchart LR` diagram string visualizing `sources -> steps -> targets`.

### 6.2 Builder (`core/builder.py`)
- **Inputs:** Validated `LineageGraph` (plus optional source table paths/hints).
- **Deterministic Code Generation:**
  - Generates clean, PEP-8, commented PySpark (local mode `SparkSession.builder.master("local[*]")`, DataFrame API) with **one Python function per step** (`step_<id>(...) -> DataFrame`) plus a `run_pipeline(spark, source_dfs)` orchestrator function.
  - Uses `sqlglot` (`read="tsql", write="spark"`) to transpile SQL expressions deterministically.
  - Translates T-SQL integer-division semantics (`CAST(a AS DOUBLE) / b` vs `a / b` truncation in T-SQL) explicitly and documents assumptions in `MigrationResult.assumptions`.
  - Produces `legacy_sql_by_target`: DuckDB-executable SQL statements representing the exact legacy T-SQL semantics (including T-SQL `//` integer division preservation, `ISNULL` -> `COALESCE`, `DATEDIFF`, `DATEADD`, sentinel dates) as the verification baseline.
- **Events:** Emits `AgentEvent(agent="builder", ...)` at `start`, per-target/step `progress`, and `success`/`fail`.

---

## 7. Verification Architecture (Part 2 — Contract Stubs)
- `verify/runner.py`: Executes `legacy_sql_by_target` in DuckDB and `pyspark_code` in local PySpark against identical source CSVs / edge-case datasets.
- `verify/differ.py`: Compares output row counts, missing/extra keys, and per-column value equality (handling float tolerances and NULL parity) to produce `DiffResult`.
- `verify/fixer.py`: Feeds failing `DiffResult` evidence back into `builder` / `llm` to repair semantic drift (e.g., integer division, NULL equality, rounding mode, SCD2 boundary tie-breaking).
- `verify/report.py` & `app/streamlit_app.py`: Renders proof certificates and live `events.jsonl` progress.
