# ParityForge — 90-Second Backup Video Recording Guide

Record a clean `1920x1080` MP4 backup video in case projector Wi-Fi, VPN, or laptop display fails on demo day.

## 1. Setup Before Recording
1. Close notifications, Slack/Teams, and extra browser tabs; set browser zoom to `100%` (fullscreen `F11`).
2. Run `run_demo.bat` (or `.\.venv\Scripts\python.exe -m streamlit run app/streamlit_app.py`).
3. Verify sidebar:
   - Input Source: `Built-in Dataset Pipelines`
   - Pipeline: `pipeline_b_account_risk_scd2`
   - Execution Mode: `Demo mode (60-75s paced replay)`
   - Check `Demonstrate seeded-flaw auto-repair`
   - Set **Demo pacing (seconds)** to `55` (leaves 35s for intro, Stage 3 scroll, HTML export, and Governance tab within a 90s clip!).
4. Open OBS Studio / Windows Snipping Tool (`Win + Shift + R`) capturing the browser window only at 1080p / 30fps.

## 2. Beat-by-Beat 90-Second Recording Script
- **0:00 – 0:12 (Hook & Stage 1):** Hover over header `"ParityForge: we don't ask you to trust the migration. We prove it."` and Metrics Strip (`3` pipelines, `136,247` rows). Point cursor along Stage 1 SVG DAG (`src_financial_txns -> build_scd2_history -> dim_account_risk_scd2`).
- **0:12 – 0:15 (Trigger):** Click **Run Migration & Proof**.
- **0:15 – 0:42 (Stage 2 — Mismatch Caught):** Scroll gently to Stage 2. Wait for **Tester** chip to turn `ALERT` (`6,115 mismatches detected` on `effective_to`).
- **0:42 – 1:05 (Stage 2 — Fixer Repaired):** Hold cursor on the emerald **Fixer Iteration 1** card showing `6,115 mismatches detected, patched build_scd2_history, 0 mismatches (PASS)` and the `Patch source` provenance pill.
- **1:05 – 1:20 (Stage 3 — Proof & Export):** Scroll to **PARITY ACHIEVED (`98.00 / 100`)**, pan across side-by-side SQL vs PySpark, Per-Target Diff Table, Edge-Case Heatmap, and click **Export Self-Contained HTML Parity Report**.
- **1:20 – 1:30 (Governance):** Click **Governance & Security** tab, pause 4 seconds on the **Cache Provenance Audit Table** and Zero-PII attestation, and stop recording.

## 3. Post-Recording Check
- Play back the MP4 at 1x speed: verify audio is crisp, no text is clipped, and `PARITY ACHIEVED 98.00 / 100` is legible.
- Save the video alongside `dist/ParityForge_demo_pack.zip` and `runs/demo_set/demo_flaw_b/parity_report.html`.
