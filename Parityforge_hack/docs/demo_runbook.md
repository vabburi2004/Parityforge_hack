# ParityForge — Second-by-Second Demo Runbook

## Pre-Flight (30 seconds before presenting)
1. Open terminal in `Parityforge_hack` and launch the UI:
   ```powershell
   .\.venv\Scripts\python.exe -m streamlit run app/streamlit_app.py
   ```
   (Or run `make demo`.)
2. Verify in the sidebar:
   - **Input Source:** `Built-in Dataset Pipelines`
   - **Pipeline:** `pipeline_b_account_risk_scd2`
   - **Execution Mode:** `Demo mode (60-75s paced replay)`
   - **Demonstrate seeded-flaw auto-repair:** **Checked**
   - **Demo pacing (seconds):** `65` (or adjust to `35` if short on time; `65` is default).
3. Keep the browser zoomed cleanly at `100%` on the **Migration & Proof** tab.

---

## Live Demo Sequence (65-Second Paced Flow)

| Time | What to Click | What Happens on Screen | What to Say |
|---|---|---|---|
| `0:00 – 0:08` | Point to **Top Metrics Strip** & **Stage 1 (Understand)** | Shows `3` pipelines migrated, `12` tier checks (`185,757` rows), `22` edge cases covered, `1` fix iteration, and editable engineer-hours saved estimate. Stage 1 shows the offline SVG lineage DAG (`src_financial_txns -> derive_risk_state -> filter_state_changes -> build_scd2_history -> dim_account_risk_scd2`). | *"Before running a single line of Spark, ParityForge parses the `.dtsx` XML and T-SQL deterministically into a validated lineage graph and profiles the data quirks—like the 5 timestamp collisions in these 12,000 AML transfers."* |
| `0:08 – 0:12` | Click **Run Migration & Proof** in the sidebar | Stage 2 progress bar starts; **Parser** and **Builder** chips turn `RUNNING` -> `PASS`. | *"I've injected a realistic migration bug: an SCD Type 2 `effective_to` timestamp missing the `-1 second` offset. Let's watch the 4 agents go to work."* |
| `0:12 – 0:30` | Scroll gently to **Stage 2 — Agents at Work** | **Tester** runs DuckDB vs PySpark on `edge_cases` + `baseline`, turns `ALERT`, and logs `Initial verification: MISMATCH DETECTED`. | *"Tester generates synthetic edge cases from the rules—reverted keys, unchanged collapses, timestamp ties—and catches 6,115 `effective_to` mismatches immediately."* |
| `0:30 – 0:50` | Point to the **Fixer Iteration 1** emerald card | **Fixer** turns `WORKING` -> displays `Fixer Iteration 1: 6,115 mismatches detected, patched build_scd2_history, 0 mismatches (PASS)` and turns `PASS`. | *"Fixer never touches the legacy baseline. It sends only the diff examples and failing step, patches `TIMESTAMPADD(SECOND, -1, ...)`, re-runs Spark, and clears every mismatch in one iteration."* |
| `0:50 – 1:05` | Scroll to **Stage 3 — Proof** & click **Export Self-Contained HTML Parity Report** | Shows **`PARITY ACHIEVED`** banner (**`98.00 / 100`**), side-by-side DuckDB SQL vs PySpark, Per-Target Diff Table (`52/52`, `7,872/7,872`, `48,160/48,160`), Edge-Case Coverage Heatmap (6 green cells), and downloads `parity_report_demo_flaw_b.html`. | *"Finally, 100k-row scale verification passes in 18.4s on Spark vs 1.96s on DuckDB, scoring 98 out of 100. And with one click, the client gets a self-contained HTML proof certificate."* |
| `1:05 – 1:15` | Switch briefly to **Governance & Security** tab | Shows 100% synthetic data attestation, zero raw rows sent to models, `temperature=0`, SHA-256 `cache/` count, and offline Replay guarantee. | *"Zero raw rows ever leave the environment—only schemas and aggregate statistics."* |

---

## Fallback Protocol (If Anything Fails Live)
1. **If Live mode or live PySpark times out / hits a missing API key:**
   - Immediately switch **Execution Mode** in the sidebar to **`Demo mode (60-75s paced replay)`** and click **Run Migration & Proof**. Demo mode streams the authentic pre-recorded `runs/demo_flaw_b/events.jsonl` and artifacts completely offline with zero network and zero JVM startup risk.
2. **If Streamlit browser tab disconnects:**
   - Show the already-exported HTML report directly in any browser (`runs/demo_set/demo_flaw_b/parity_report.html`), or run `make demo-flaw` in terminal to print the Markdown `ParityReport`.
