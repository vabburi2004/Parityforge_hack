"""ParityForge Streamlit Product UI — Understand, Agents at Work, Proof & Governance."""

from __future__ import annotations

import html as _html
import json
import sys
import tempfile
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

# Ensure repo root is importable when launched via `streamlit run app/streamlit_app.py`
_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

import streamlit as st
import streamlit.components.v1 as components

from app.events import read_events
from core.parser import parse_pipeline
from core.schema import AgentEvent, LineageGraph
from orchestrator import PIPELINE_REGISTRY, run_end_to_end
from verify.report import ParityReport, render_report_html
from verify.seeded_flaws import inject_seeded_flaw

_FAVICON_SVG = (
    "data:image/svg+xml,"
    "%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 64 64'%3E"
    "%3Crect width='64' height='64' rx='14' fill='%230b1120'/%3E"
    "%3Cpath d='M32 8L52 16V30C52 43 43 52 32 56C21 52 12 43 12 30V16L32 8Z' "
    "fill='%23065f46' stroke='%2310b981' stroke-width='3'/%3E"
    "%3Cpath d='M23 32L29 38L42 25' fill='none' stroke='%2334d399' stroke-width='4' "
    "stroke-linecap='round' stroke-linejoin='round'/%3E"
    "%3C/svg%3E"
)

st.set_page_config(
    page_title="ParityForge — Verifiable ETL Migration",
    page_icon=_FAVICON_SVG,
    layout="wide",
    initial_sidebar_state="expanded",
)

_CUSTOM_CSS = """
<style>
  .stApp { background-color: #0b1120; color: #e5e7eb; }
  .block-container { padding-top: 3.1rem !important; padding-bottom: 1.5rem !important; }
  section[data-testid="stSidebar"] { background-color: #0f172a; border-right: 1px solid #1e293b; }
  .pf-hero {
    background: linear-gradient(135deg, #0f172a 0%, #091e2c 60%, #064e3b 100%);
    border: 1px solid #1e293b; border-radius: 12px; padding: 12px 20px; margin-bottom: 10px;
  }
  .pf-title { font-size: 21px; font-weight: 800; color: #f8fafc; margin: 0 0 2px; letter-spacing: -0.02em; }
  .pf-sub { font-size: 12.5px; color: #94a3b8; margin: 0; }
  .pf-card {
    background: #111827; border: 1px solid #1f2937; border-radius: 10px;
    padding: 12px 14px; margin-bottom: 10px;
  }
  .pf-metric-card {
    background: #111827; border: 1px solid #1f2937; border-radius: 10px;
    padding: 9px 12px; text-align: left;
  }
  .pf-metric-lbl { font-size: 10.5px; text-transform: uppercase; letter-spacing: 0.06em; color: #94a3b8; }
  .pf-metric-val { font-size: 20px; font-weight: 800; color: #f8fafc; margin-top: 1px; }
  .pf-metric-note { font-size: 10.5px; color: #64748b; margin-top: 1px; }
  .pf-agent-chip {
    background: #0f172a; border: 1px solid #1e293b; border-radius: 10px;
    padding: 10px 10px; text-align: center; min-width: 0; overflow: hidden;
  }
  .pf-badge {
    display: inline-block; padding: 3px 10px; border-radius: 999px;
    font-size: 11px; font-weight: 700; letter-spacing: 0.04em;
  }
  .b-pass { background: #065f46; color: #a7f3d0; }
  .b-fail { background: #991b1b; color: #fecaca; }
  .b-run  { background: #1e3a8a; color: #bfdbfe; }
  .b-idle { background: #1f2937; color: #9ca3af; }
  .pf-parity-banner {
    border-radius: 14px; padding: 22px 26px; margin: 14px 0 18px;
    display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 16px;
  }
  .pf-parity-pass {
    background: linear-gradient(135deg, #064e3b 0%, #0f172a 100%);
    border: 1.5px solid #10b981;
  }
  .pf-parity-fail {
    background: linear-gradient(135deg, #7f1d1d 0%, #0f172a 100%);
    border: 1.5px solid #ef4444;
  }
  .pf-table { width: 100%; border-collapse: collapse; font-size: 13px; }
  .pf-table th, .pf-table td {
    padding: 9px 10px; border-bottom: 1px solid #1f2937; text-align: left; vertical-align: top;
  }
  .pf-table th { color: #94a3b8; background: #0f172a; font-weight: 600; }
  .pf-table td.num { text-align: right; font-variant-numeric: tabular-nums; }
  .pf-heat { display: grid; grid-template-columns: repeat(auto-fit, minmax(260px, 1fr)); gap: 10px; }
  .pf-heat-cell {
    border-radius: 10px; padding: 12px 14px; font-size: 12.5px;
  }
  .pf-heat-pass { background: rgba(6, 95, 70, 0.35); border: 1px solid #10b981; }
  .pf-heat-fail { background: rgba(153, 27, 27, 0.35); border: 1px solid #ef4444; }
  .pf-log-line {
    font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
    font-size: 12px; padding: 6px 10px; border-left: 3px solid #334155;
    background: #0f172a; margin-bottom: 6px; border-radius: 0 6px 6px 0;
  }
</style>
"""
st.markdown(_CUSTOM_CSS, unsafe_allow_html=True)

_DATASET_SUMMARIES: dict[str, str] = {
    "pipeline_a_fraud_enrichment": (
        "**Dataset 1 (`dataset-1`)** — 10,000 card/digital transactions, 1,000 customers (`loan_status` 33.60% NULL), "
        "200 synthetic merchants (`Merchant_1`..`Merchant_200`), 1,500 devices (multi-device fan-out trap). "
        "Filters out 3,331 Refunds -> 6,669 verified baseline rows."
    ),
    "pipeline_b_account_risk_scd2": (
        "**Dataset 3 (`dataset-3`)** — 12,000 AML account-to-account transfers (`ACC00000`–`ACC01799`) across Q1 2025, "
        "including 5 timestamp collisions resolved by `(event_ts, last_txn_id)` tie-breaking, producing 7,872 SCD Type 2 intervals."
    ),
    "pipeline_c_merchant_tier_agg": (
        "**Dataset 2 (`dataset-2`)** — 1,000,000 banking transactions (10k seeded baseline / 100k scale tier) × 60,000 customers. "
        "Traps unmatched `customer_id = 0` (`UNREGISTERED` bucket), tiered fees, `.5` rounding, and T-SQL integer division."
    ),
}

_DEMO_RUN_MAP: dict[tuple[str, bool], str] = {
    ("pipeline_a_fraud_enrichment", False): "demo_clean_a",
    ("pipeline_b_account_risk_scd2", False): "demo_clean_b",
    ("pipeline_c_merchant_tier_agg", False): "demo_clean_c",
    ("pipeline_b_account_risk_scd2", True): "demo_flaw_b",
}


_DEMO_SET_DIR = Path("runs/demo_set")


def _esc(val: Any) -> str:
    return _html.escape(str(val))


def _load_real_portfolio_metrics(runs_dir: Path = _DEMO_SET_DIR) -> dict[str, Any]:
    """Aggregate strictly real metrics from curated runs under runs/demo_set/ (no double counting)."""
    canonical_runs = ["demo_clean_a", "demo_clean_b", "demo_clean_c", "demo_flaw_b"]
    found_dirs = [runs_dir / r for r in canonical_runs if (runs_dir / r / "parity_report.json").exists()]
    if not found_dirs and runs_dir.exists():
        found_dirs = [
            d for d in sorted(runs_dir.iterdir())
            if d.is_dir() and (d / "parity_report.json").exists()
        ]

    pipelines_passed: set[str] = set()
    tier_checks = 0
    rows_verified = 0
    edge_cases_covered = 0
    fix_iterations = 0

    for d in found_dirs:
        try:
            rep = ParityReport.model_validate_json((d / "parity_report.json").read_text(encoding="utf-8"))
        except Exception:
            continue
        if rep.passed:
            pipelines_passed.add(rep.pipeline_id)
        for diffs in rep.diffs_by_tier.values():
            for diff in diffs:
                tier_checks += 1
                rows_verified += diff.row_count_legacy
        edge_cases_covered += len(rep.edge_case_coverage)
        fix_iterations += rep.iterations_used

    return {
        "pipelines_migrated": len(pipelines_passed),
        "runs_completed": len(found_dirs),
        "tier_checks": tier_checks,
        "rows_verified": rows_verified,
        "edge_cases_covered": edge_cases_covered,
        "fix_iterations": fix_iterations,
    }


def _render_offline_lineage_svg(graph: LineageGraph) -> str:
    """Render a clean offline SVG DAG from LineageGraph (requires zero internet)."""
    col_x = [20, 340, 680]
    box_w, box_h = 240, 48
    gap_y = 18

    n_rows = max(len(graph.sources), len(graph.steps), len(graph.targets), 1)
    height = max(210, n_rows * (box_h + gap_y) + 54)
    width = 960

    coords: dict[str, tuple[int, int]] = {}
    nodes_svg: list[str] = []

    def _draw_col(items: list[tuple[str, str, str, str]], x: int) -> None:
        total_h = len(items) * box_h + max(0, len(items) - 1) * gap_y
        start_y = max(36, (height - total_h) // 2)
        for idx, (nid, title, sub, fill) in enumerate(items):
            y = start_y + idx * (box_h + gap_y)
            coords[nid] = (x, y)
            nodes_svg.append(
                f'<rect x="{x}" y="{y}" width="{box_w}" height="{box_h}" rx="8" '
                f'fill="{fill}" stroke="#334155" stroke-width="1.5"/>'
                f'<text x="{x + 12}" y="{y + 20}" fill="#f8fafc" font-size="12" '
                f'font-weight="700" font-family="ui-monospace, monospace">{_esc(title[:28])}</text>'
                f'<text x="{x + 12}" y="{y + 37}" fill="#94a3b8" font-size="11" '
                f'font-family="sans-serif">{_esc(sub[:34])}</text>'
            )

    _draw_col([(s.name, s.name, s.table, "#0f172a") for s in graph.sources], col_x[0])
    _draw_col([(st.id, st.id, f"step: {st.type}", "#172554") for st in graph.steps], col_x[1])
    _draw_col([(t.name, t.name, f"target ({len(t.columns)} cols)", "#064e3b") for t in graph.targets], col_x[2])

    edges_svg: list[str] = []
    for st in graph.steps:
        if st.id not in coords:
            continue
        tx, ty = coords[st.id]
        for inp in st.inputs:
            if inp in coords:
                sx, sy = coords[inp]
                x1, y1 = sx + box_w, sy + box_h // 2
                x2, y2 = tx, ty + box_h // 2
                mx = (x1 + x2) // 2
                edges_svg.append(
                    f'<path d="M {x1} {y1} C {mx} {y1}, {mx} {y2}, {x2} {y2}" '
                    f'fill="none" stroke="#38bdf8" stroke-width="1.8" marker-end="url(#arrow)"/>'
                )
    for tgt in graph.targets:
        if tgt.name in coords and tgt.from_step in coords:
            sx, sy = coords[tgt.from_step]
            tx, ty = coords[tgt.name]
            x1, y1 = sx + box_w, sy + box_h // 2
            x2, y2 = tx, ty + box_h // 2
            mx = (x1 + x2) // 2
            edges_svg.append(
                f'<path d="M {x1} {y1} C {mx} {y1}, {mx} {y2}, {x2} {y2}" '
                f'fill="none" stroke="#34d399" stroke-width="2" marker-end="url(#arrow-green)"/>'
            )

    return f"""
    <div style="background:#070d19;border:1px solid #1e293b;border-radius:12px;padding:12px;overflow-x:auto;">
      <svg viewBox="0 0 {width} {height}" width="100%" height="{height}" xmlns="http://www.w3.org/2000/svg">
        <defs>
          <marker id="arrow" markerWidth="8" markerHeight="8" refX="7" refY="4" orient="auto">
            <path d="M0,0 L8,4 L0,8 Z" fill="#38bdf8"/>
          </marker>
          <marker id="arrow-green" markerWidth="8" markerHeight="8" refX="7" refY="4" orient="auto">
            <path d="M0,0 L8,4 L0,8 Z" fill="#34d399"/>
          </marker>
        </defs>
        <text x="20" y="20" fill="#64748b" font-size="11" font-weight="700" font-family="sans-serif">SOURCES</text>
        <text x="340" y="20" fill="#64748b" font-size="11" font-weight="700" font-family="sans-serif">TRANSFORMATIONS</text>
        <text x="680" y="20" fill="#64748b" font-size="11" font-weight="700" font-family="sans-serif">TARGETS</text>
        {''.join(edges_svg)}
        {''.join(nodes_svg)}
      </svg>
    </div>
    """


def _render_agent_timeline(events: list[AgentEvent], placeholder: Any, *, show_logs: bool = False) -> None:
    """Render 4-agent status chips + streaming log + Fixer attempt cards."""
    agent_order = [("parser", "Parser"), ("builder", "Builder"), ("tester", "Tester"), ("fixer", "Fixer")]
    latest_status: dict[str, str] = {a: "idle" for a, _ in agent_order}
    latest_msg: dict[str, str] = {a: "Waiting" for a, _ in agent_order}
    for ev in events:
        if ev.agent in latest_status:
            latest_status[ev.agent] = ev.status
            latest_msg[ev.agent] = ev.message

    chip_class = {"start": "b-run", "progress": "b-run", "success": "b-pass", "fail": "b-fail", "idle": "b-idle"}
    chip_label = {"start": "RUNNING", "progress": "WORKING", "success": "PASS", "fail": "ALERT", "idle": "IDLE"}

    chips_html = ['<div style="display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:8px;margin-bottom:10px;">']
    for key, title in agent_order:
        st_val = latest_status[key]
        chips_html.append(
            f'<div class="pf-agent-chip">'
            f'<div style="font-weight:700;font-size:14px;margin-bottom:6px;">{title}</div>'
            f'<span class="pf-badge {chip_class.get(st_val, "b-idle")}">{chip_label.get(st_val, "IDLE")}</span>'
            f'<div style="font-size:11px;color:#94a3b8;margin-top:6px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;">'
            f'{_esc(latest_msg[key][:60])}</div></div>'
        )
    chips_html.append("</div>")

    # Highlight Fixer iteration story if present
    fixer_cards: list[str] = []
    initial_mismatch_msg = ""
    for ev in events:
        if ev.agent == "fixer" and ev.status == "start":
            diffs_map = ev.payload.get("diffs", {})
            total_m = 0
            for tier_ds in diffs_map.values():
                for d in tier_ds:
                    total_m += sum(cm.get("count", 0) for cm in d.get("column_mismatches", []))
                    total_m += d.get("missing_rows", 0) + d.get("extra_rows", 0)
            if total_m:
                initial_mismatch_msg = f"{total_m:,} mismatches detected"
        if ev.agent == "fixer" and ev.status == "progress" and "iteration" in ev.payload:
            it = ev.payload["iteration"]
            hyp = ev.payload.get("hypothesis", "")
            passed_now = ev.payload.get("passed", False)
            outcome_txt = "0 mismatches (PASS)" if passed_now else "mismatches remain"
            prefix = f"{initial_mismatch_msg}, " if initial_mismatch_msg else ""
            prov = ev.payload.get("provenance") or {}
            prov_src = prov.get("source", "authored-fixture")
            prov_model = prov.get("model", "parityforge-deterministic-seed")
            prov_label = (
                f"Live model ({prov_model})"
                if prov_src == "live-llm"
                else f"Recorded fixture ({prov_model})"
            )
            fixer_cards.append(
                f'<div class="pf-card" style="border-color:#10b981;background:#071c19;">'
                f'<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px;margin-bottom:4px;">'
                f'<span style="font-weight:700;color:#34d399;">'
                f'Fixer Iteration {it}: {prefix}patched <code>{_esc(ev.payload.get("failing_step", ""))}</code>, {outcome_txt}</span>'
                f'<span class="pf-badge b-idle">Patch source: {_esc(prov_label)}</span></div>'
                f'<div style="font-size:12.5px;color:#cbd5e1;"><strong>Hypothesis:</strong> {_esc(hyp)}</div>'
                f'</div>'
            )

    logs_html: list[str] = []
    if show_logs:
        for ev in events[-14:]:
            ts_str = ev.ts.strftime("%H:%M:%S")
            color = {"success": "#10b981", "fail": "#ef4444", "start": "#38bdf8", "progress": "#60a5fa"}.get(ev.status, "#334155")
            logs_html.append(
                f'<div class="pf-log-line" style="border-left-color:{color};">'
                f'<span style="color:#64748b;">[{ts_str}]</span> '
                f'<strong style="color:#e2e8f0;">[{_esc(ev.agent.upper())}]</strong> '
                f'{_esc(ev.message)}</div>'
            )

    placeholder.markdown(
        "".join(chips_html) + "".join(fixer_cards) + "".join(logs_html),
        unsafe_allow_html=True,
    )


def _load_run_artifacts(run_dir: Path) -> dict[str, Any] | None:
    """Safely load run artifacts; return None on missing/corrupted files without raising tracebacks."""
    try:
        report_file = run_dir / "parity_report.json"
        lineage_file = run_dir / "lineage.json"
        code_file = run_dir / "migrated_pipeline.py"
        if not (report_file.exists() and lineage_file.exists() and code_file.exists()):
            return None
        report = ParityReport.model_validate_json(report_file.read_text(encoding="utf-8"))
        lineage = LineageGraph.model_validate_json(lineage_file.read_text(encoding="utf-8"))
        mermaid = (run_dir / "lineage.mmd").read_text(encoding="utf-8") if (run_dir / "lineage.mmd").exists() else ""
        pyspark_code = code_file.read_text(encoding="utf-8")
        legacy_sql_by_target: dict[str, str] = {}
        for f in sorted(run_dir.glob("legacy_*.sql")):
            legacy_sql_by_target[f.stem.replace("legacy_", "", 1)] = f.read_text(encoding="utf-8")
        events = read_events(run_dir.name, runs_dir=run_dir.parent)
        return {
            "report": report,
            "lineage": lineage,
            "mermaid": mermaid,
            "pyspark_code": pyspark_code,
            "legacy_sql_by_target": legacy_sql_by_target,
            "events": events,
        }
    except Exception:
        return None


def _render_parity_banner(report: ParityReport, target_box: Any = None) -> None:
    banner_cls = "pf-parity-pass" if report.passed else "pf-parity-fail"
    banner_txt = "PARITY ACHIEVED" if report.passed else "PARITY MISMATCH"
    badge_cls = "b-pass" if report.passed else "b-fail"
    scale_txt = (
        f"Scale (100k): DuckDB {report.scale_runtime_legacy_s:.2f}s vs PySpark {report.scale_runtime_new_s:.2f}s"
        if report.scale_runtime_legacy_s is not None and report.scale_runtime_new_s is not None
        else "Scale run N/A"
    )
    html_block = (
        f'<div class="pf-parity-banner {banner_cls}" style="margin:0 0 10px 0;padding:14px 18px;">'
        f'<div>'
        f'<span class="pf-badge {badge_cls}">{banner_txt}</span>'
        f'<div style="font-size:19px;font-weight:800;color:#f8fafc;margin-top:4px;">{banner_txt} &mdash; <code>{_esc(report.pipeline_id)}</code></div>'
        f'<div style="font-size:12px;color:#cbd5e1;margin-top:2px;">Run <code>{_esc(report.run_id)}</code> &bull; Fix Iterations: {report.iterations_used}/{report.max_iterations} &bull; {_esc(scale_txt)}</div>'
        f'</div>'
        f'<div style="text-align:right;">'
        f'<div style="font-size:32px;font-weight:900;color:#34d399;line-height:1;">{report.confidence_score:.2f}</div>'
        f'<div style="font-size:10px;text-transform:uppercase;letter-spacing:0.08em;color:#cbd5e1;">Confidence / 100</div>'
        f'</div></div>'
    )
    if target_box is not None:
        target_box.markdown(html_block, unsafe_allow_html=True)
    else:
        st.markdown(html_block, unsafe_allow_html=True)


def _render_proof_stage(artifacts: dict[str, Any], *, include_banner: bool = False) -> None:
    report: ParityReport = artifacts["report"]
    lineage: LineageGraph = artifacts["lineage"]
    legacy_sql_by_target: dict[str, str] = artifacts["legacy_sql_by_target"]
    pyspark_code: str = artifacts["pyspark_code"]

    if include_banner:
        _render_parity_banner(report)

    c1, c2 = st.columns(2)
    with c1:
        st.markdown("**Legacy Baseline SQL (DuckDB)**")
        joined_sql = "\n\n".join(f"-- Target: {t}\n{s}" for t, s in legacy_sql_by_target.items())
        st.code(joined_sql, language="sql")
    with c2:
        st.markdown("**Generated PySpark (DataFrame API)**")
        st.code(pyspark_code, language="python")

    st.markdown("**Per-Target Parity Diff Table**")
    diff_rows = []
    for tier, diffs in report.diffs_by_tier.items():
        for d in diffs:
            b = '<span class="pf-badge b-pass">PASS</span>' if d.passed else '<span class="pf-badge b-fail">FAIL</span>'
            diff_rows.append(
                f"<tr><td>{_esc(tier)}</td><td><code>{_esc(d.target)}</code></td>"
                f"<td class='num'>{d.row_count_legacy:,}</td><td class='num'>{d.row_count_new:,}</td>"
                f"<td class='num'>{d.missing_rows:,}</td><td class='num'>{d.extra_rows:,}</td>"
                f"<td class='num'>{len(d.column_mismatches)}</td><td>{b}</td></tr>"
            )
    st.markdown(
        '<table class="pf-table"><thead><tr>'
        '<th>Tier</th><th>Target</th><th>Legacy Rows</th><th>PySpark Rows</th>'
        '<th>Missing</th><th>Extra</th><th>Col Mismatches</th><th>Status</th>'
        f'</tr></thead><tbody>{"".join(diff_rows)}</tbody></table>',
        unsafe_allow_html=True,
    )

    st.markdown("**Edge-Case Coverage Heatmap**")
    heat_cells = []
    for ec in report.edge_case_coverage:
        cls = "pf-heat-pass" if ec.passed else "pf-heat-fail"
        b = '<span class="pf-badge b-pass">PASS</span>' if ec.passed else '<span class="pf-badge b-fail">FAIL</span>'
        heat_cells.append(
            f'<div class="pf-heat-cell {cls}">'
            f'<div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:4px;">'
            f'<code>{_esc(ec.case_id)}</code>{b}</div>'
            f'<div style="color:#94a3b8;font-size:11px;margin-bottom:4px;">{_esc(ec.category)}</div>'
            f'<div style="color:#e2e8f0;">{_esc(ec.targeted_rule)}</div>'
            f'</div>'
        )
    st.markdown(f'<div class="pf-heat">{"".join(heat_cells)}</div>', unsafe_allow_html=True)

    html_export = render_report_html(
        report,
        lineage=lineage,
        legacy_sql_by_target=legacy_sql_by_target,
        pyspark_code=pyspark_code,
    )
    st.write("")
    st.download_button(
        label="Export Self-Contained HTML Parity Report",
        data=html_export,
        file_name=f"parity_report_{report.run_id}.html",
        mime="text/html",
        key=f"export_html_{report.run_id}",
        use_container_width=True,
    )


# ---------------------------------------------------------------------------
# Header & Real Metrics Strip
# ---------------------------------------------------------------------------
st.markdown(
    '<div class="pf-hero">'
    '<div class="pf-title">ParityForge: we don\'t ask you to trust the migration. We prove it.</div>'
    '<div class="pf-sub">Deterministic-first SSIS (.dtsx) &amp; T-SQL to PySpark compiler with automated DuckDB parity verification and LLM-assisted repair.</div>'
    '</div>',
    unsafe_allow_html=True,
)

metrics = _load_real_portfolio_metrics()
m1, m2, m3, m4, m5 = st.columns(5)
with m1:
    st.markdown(
        f'<div class="pf-metric-card"><div class="pf-metric-lbl">Pipelines Migrated</div>'
        f'<div class="pf-metric-val">{metrics["pipelines_migrated"]}</div>'
        f'<div class="pf-metric-note">Verified across {metrics["runs_completed"]} recorded runs</div></div>',
        unsafe_allow_html=True,
    )
with m2:
    st.markdown(
        f'<div class="pf-metric-card"><div class="pf-metric-lbl">Test Cases Run</div>'
        f'<div class="pf-metric-val">{metrics["tier_checks"]} tiers</div>'
        f'<div class="pf-metric-note">{metrics["rows_verified"]:,} output rows diffed</div></div>',
        unsafe_allow_html=True,
    )
with m3:
    st.markdown(
        f'<div class="pf-metric-card"><div class="pf-metric-lbl">Edge Cases Covered</div>'
        f'<div class="pf-metric-val">{metrics["edge_cases_covered"]}</div>'
        f'<div class="pf-metric-note">Nulls, rounding, SCD2, int-div</div></div>',
        unsafe_allow_html=True,
    )
with m4:
    st.markdown(
        f'<div class="pf-metric-card"><div class="pf-metric-lbl">Fix Iterations</div>'
        f'<div class="pf-metric-val">{metrics["fix_iterations"]}</div>'
        f'<div class="pf-metric-note">Seeded-flaw auto-repairs logged</div></div>',
        unsafe_allow_html=True,
    )
with m5:
    hrs_assumption = st.number_input(
        "Est. hrs saved / pipeline (editable assumption)",
        min_value=1,
        max_value=200,
        value=24,
        step=2,
        help="Editable planning estimate: manual SSIS/T-SQL rewrite + parity QA hours avoided per pipeline.",
    )
    est_hours = metrics["pipelines_migrated"] * hrs_assumption
    st.markdown(
        f'<div class="pf-metric-card"><div class="pf-metric-lbl">Est. Engineer-Hours Saved</div>'
        f'<div class="pf-metric-val">{est_hours} hrs</div>'
        f'<div class="pf-metric-note">Estimate: {metrics["pipelines_migrated"]} &times; {hrs_assumption}h assumption</div></div>',
        unsafe_allow_html=True,
    )

# ---------------------------------------------------------------------------
# Sidebar Controls
# ---------------------------------------------------------------------------
with st.sidebar:
    st.header("Migration Controls")
    input_source = st.radio(
        "Input Source",
        ["Built-in Dataset Pipelines", "Upload custom .dtsx"],
        index=0,
    )

    selected_pipeline = "pipeline_b_account_risk_scd2"
    uploaded_dtsx = None
    uploaded_sql = None
    if input_source == "Built-in Dataset Pipelines":
        selected_pipeline = st.selectbox(
            "Pipeline",
            list(PIPELINE_REGISTRY.keys()),
            index=1,
        )
    else:
        uploaded_dtsx = st.file_uploader("Upload SSIS package (.dtsx)", type=["dtsx", "xml"])
        uploaded_sql = st.file_uploader("Optional T-SQL companion (queries.sql)", type=["sql"])

    exec_mode = st.selectbox(
        "Execution Mode",
        ["Demo mode (60-75s paced replay)", "Replay (offline cache)", "Live (API / Ollama)"],
        index=0,
    )
    seeded_flaw_demo = st.checkbox(
        "Demonstrate seeded-flaw auto-repair",
        value=(selected_pipeline == "pipeline_b_account_risk_scd2"),
        help="Injects a realistic bug (e.g., SCD2 off-by-one end date) so Fixer detects and repairs it live.",
    )
    demo_duration_s = 65
    if exec_mode.startswith("Demo"):
        demo_duration_s = st.slider("Demo pacing (seconds)", min_value=5, max_value=75, value=65)

    run_clicked = st.button("Run Migration & Proof", type="primary", use_container_width=True)

# ---------------------------------------------------------------------------
# Main Tabs
# ---------------------------------------------------------------------------
tab_main, tab_gov = st.tabs(["Migration & Proof", "Governance & Security"])

with tab_main:
    if input_source == "Upload custom .dtsx":
        if uploaded_dtsx is None:
            st.info("Upload a `.dtsx` XML file in the sidebar to inspect its lineage and business rules.")
        else:
            try:
                with tempfile.TemporaryDirectory() as td:
                    tdir = Path(td)
                    (tdir / "package.dtsx").write_bytes(uploaded_dtsx.getvalue())
                    if uploaded_sql is not None:
                        (tdir / "queries.sql").write_bytes(uploaded_sql.getvalue())
                    up_graph, up_mmd = parse_pipeline(tdir, llm_mode="replay")
                st.subheader("Stage 1 — Understand (Uploaded SSIS Package)")
                st.markdown(_render_offline_lineage_svg(up_graph), unsafe_allow_html=True)
                with st.expander("Mermaid Flowchart & Parsed Steps"):
                    st.code(up_mmd, language="mermaid")
                    st.json(up_graph.model_dump())
                if run_clicked:
                    st.warning(
                        "Custom uploaded .dtsx packages are parsed into LineageGraph and Mermaid above. "
                        "Full DuckDB vs PySpark execution requires registered dataset tables; select a built-in pipeline to run the end-to-end proof."
                    )
            except Exception:
                st.error(
                    "Could not parse the uploaded file. Please verify it is valid SSIS `.dtsx` XML containing `<pipeline>` components and paths."
                )
    else:
        selection_key = (selected_pipeline, seeded_flaw_demo, exec_mode)
        if st.session_state.get("last_selection") != selection_key and not run_clicked:
            st.session_state.pop("last_artifacts", None)
            st.session_state["last_selection"] = selection_key

        col_s2, col_s3 = st.columns([1.05, 1.0])
        with col_s2:
            hdr_badge = (
                ' <span class="pf-badge b-run" style="margin-left:8px;">Replay of a recorded run</span>'
                if (exec_mode.startswith("Demo") or exec_mode.startswith("Replay"))
                else ""
            )
            st.markdown(
                f'<div style="font-size:16px;font-weight:700;margin-bottom:6px;">Stage 2 &mdash; Agents at Work{hdr_badge}</div>',
                unsafe_allow_html=True,
            )
            timeline_box = st.empty()
        with col_s3:
            st.markdown(
                '<div style="font-size:16px;font-weight:700;margin-bottom:6px;">Stage 3 &mdash; Proof Verdict</div>',
                unsafe_allow_html=True,
            )
            banner_box = st.empty()

        if run_clicked:
            st.session_state["last_selection"] = selection_key
            if exec_mode.startswith("Demo"):
                # Offline paced replay of pre-recorded verified runs under runs/demo_set/
                demo_rid = (
                    "demo_flaw_b"
                    if seeded_flaw_demo
                    else _DEMO_RUN_MAP.get((selected_pipeline, False), "demo_clean_b")
                )
                demo_dir = _DEMO_SET_DIR / demo_rid
                artifacts = _load_run_artifacts(demo_dir)
                if artifacts is None:
                    st.warning(
                        f"Curated demo run `{demo_rid}` is unavailable or incomplete under `runs/demo_set/`. "
                        "Run `make smoke` or `make verify` to generate it."
                    )
                else:
                    if seeded_flaw_demo and selected_pipeline != "pipeline_b_account_risk_scd2":
                        st.info("Demo seeded-flaw replay showcases `demo_flaw_b` (Pipeline B SCD2 end-date off-by-one auto-repair).")
                    all_events: list[AgentEvent] = artifacts["events"]
                    progress_bar = st.progress(0.0, text="Demo mode: replaying recorded agent timeline offline...")
                    delay = demo_duration_s / max(len(all_events), 1)
                    streamed: list[AgentEvent] = []
                    for idx, ev in enumerate(all_events, start=1):
                        streamed.append(ev)
                        _render_agent_timeline(streamed, timeline_box)
                        if ev.agent == "tester" and ev.status == "fail":
                            banner_box.markdown(
                                '<div class="pf-parity-banner pf-parity-fail" style="margin:0;padding:14px 18px;">'
                                '<div><span class="pf-badge b-fail">MISMATCH DETECTED</span>'
                                '<div style="font-size:17px;font-weight:800;margin-top:4px;">Tester caught parity failure &mdash; invoking Fixer</div></div>'
                                '</div>',
                                unsafe_allow_html=True,
                            )
                        elif ev.agent == "system" and ev.status == "success":
                            _render_parity_banner(artifacts["report"], banner_box)
                        progress_bar.progress(
                            idx / len(all_events),
                            text=f"Demo replay ({idx}/{len(all_events)}): [{ev.agent.upper()}] {ev.message}",
                        )
                        time.sleep(delay)
                    progress_bar.empty()
                    _render_parity_banner(artifacts["report"], banner_box)
                    st.session_state["last_artifacts"] = artifacts
            else:
                mode_key = "replay" if exec_mode.startswith("Replay") else "live"
                rid = f"ui_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:5]}"
                mig_override = None
                try:
                    if seeded_flaw_demo:
                        from core.builder import build_migration

                        g_tmp, _ = parse_pipeline(PIPELINE_REGISTRY[selected_pipeline]["dir"], llm_mode=mode_key)
                        clean_m = build_migration(g_tmp, llm_mode=mode_key)
                        mig_override, flaw_desc = inject_seeded_flaw(selected_pipeline, clean_m)
                        st.info(f"Seeded flaw injected: {flaw_desc}")

                    holder: dict[str, Any] = {}

                    def _worker() -> None:
                        try:
                            holder["report"] = run_end_to_end(
                                selected_pipeline,
                                mode=mode_key,
                                run_id=rid,
                                seed=42,
                                scale_rows=100_000,
                                migration_override=mig_override,
                            )
                        except Exception as exc:
                            holder["error"] = str(exc)

                    t = threading.Thread(target=_worker, daemon=True)
                    t.start()
                    with st.spinner(f"Running Parser -> Builder -> Tester -> Fixer ({mode_key} mode)..."):
                        while t.is_alive():
                            evs = read_events(rid)
                            _render_agent_timeline(evs, timeline_box)
                            time.sleep(0.8)
                    t.join()
                    evs = read_events(rid)
                    _render_agent_timeline(evs, timeline_box)

                    if "error" in holder:
                        err_text = holder["error"]
                        if "CacheMissError" in err_text or "cache miss" in err_text.lower():
                            st.error("Replay cache miss for this prompt. Switch to Live mode or disable seeded-flaw for custom configurations.")
                        else:
                            st.error(f"Migration verification stopped cleanly: {err_text.splitlines()[0]}")
                    else:
                        loaded = _load_run_artifacts(Path("runs") / rid)
                        if loaded is None:
                            st.warning("Run completed but some report artifacts could not be read.")
                        else:
                            _render_parity_banner(loaded["report"], banner_box)
                            st.session_state["last_artifacts"] = loaded
                except Exception as exc:
                    st.error(f"Could not start verification run: {str(exc).splitlines()[0]}")
        else:
            # Show pre-loaded curated run matching selection so judges immediately see Stage 2 + 3
            default_rid = (
                "demo_flaw_b"
                if seeded_flaw_demo
                else _DEMO_RUN_MAP.get((selected_pipeline, False), "demo_clean_b")
            )
            default_dir = _DEMO_SET_DIR / default_rid
            if "last_artifacts" not in st.session_state:
                loaded = _load_run_artifacts(default_dir)
                if loaded is not None:
                    st.session_state["last_artifacts"] = loaded
            if "last_artifacts" in st.session_state and st.session_state["last_artifacts"] is not None:
                _render_agent_timeline(st.session_state["last_artifacts"]["events"], timeline_box)
                _render_parity_banner(st.session_state["last_artifacts"]["report"], banner_box)
            else:
                _render_agent_timeline([], timeline_box)
                banner_box.info("No curated run loaded yet. Click **Run Migration & Proof** in the sidebar.")

        st.subheader("Stage 1 — Understand")
        try:
            preview_graph, preview_mmd = parse_pipeline(PIPELINE_REGISTRY[selected_pipeline]["dir"])
            col_dag, col_ds = st.columns([2.2, 1.0])
            with col_dag:
                st.markdown(_render_offline_lineage_svg(preview_graph), unsafe_allow_html=True)
                with st.expander("View Mermaid Lineage Source"):
                    st.code(preview_mmd, language="mermaid")
            with col_ds:
                st.markdown(
                    f'<div class="pf-card">'
                    f'<div style="font-weight:700;color:#38bdf8;margin-bottom:6px;">Dataset &amp; Risk Profile</div>'
                    f'<div style="font-size:13px;color:#cbd5e1;">{_DATASET_SUMMARIES[selected_pipeline]}</div>'
                    f'<hr style="border-color:#1f2937;margin:10px 0;"/>'
                    f'<div style="font-size:12px;color:#94a3b8;">'
                    f'<strong>Sources:</strong> {len(preview_graph.sources)} &bull; '
                    f'<strong>Steps:</strong> {len(preview_graph.steps)} &bull; '
                    f'<strong>Targets:</strong> {len(preview_graph.targets)}'
                    f'</div></div>',
                    unsafe_allow_html=True,
                )
        except Exception:
            st.error("Unable to load pipeline definition. Check that the `pipelines/` directory is intact.")

        if "last_artifacts" in st.session_state and st.session_state["last_artifacts"] is not None:
            with st.expander("Streaming Agent Event Log (`events.jsonl`)", expanded=False):
                log_box = st.empty()
                _render_agent_timeline(st.session_state["last_artifacts"]["events"], log_box, show_logs=True)
            st.subheader("Stage 3 — Code Proof, Diffs & Export")
            _render_proof_stage(st.session_state["last_artifacts"], include_banner=False)
        else:
            st.info("No curated run loaded yet. Click **Run Migration & Proof** in the sidebar to run and generate a Parity Report.")

with tab_gov:
    st.subheader("Governance, Privacy & Reproducibility Guarantees")
    g1, g2 = st.columns(2)
    with g1:
        st.markdown(
            '<div class="pf-card">'
            '<div style="font-weight:700;color:#34d399;margin-bottom:8px;">1. Synthetic Data &amp; Zero-PII Attestation</div>'
            '<ul style="font-size:13px;color:#cbd5e1;margin:0;padding-left:18px;">'
            '<li>All 8 source CSV files across <code>dataset-1</code>, <code>dataset-2</code>, and <code>dataset-3</code> are 100% synthetic (verified in <code>docs/dataset_audit.md</code>).</li>'
            '<li>Zero personal names, emails, phone numbers, SSNs, or real company names exist.</li>'
            '<li>All test tiers (<code>baseline</code>, <code>edge_cases</code>, <code>scale</code>) use synthetic surrogate identifiers.</li>'
            '</ul></div>',
            unsafe_allow_html=True,
        )
        st.markdown(
            '<div class="pf-card">'
            '<div style="font-weight:700;color:#38bdf8;margin-bottom:8px;">2. Model Boundary (No Raw Rows Sent)</div>'
            '<ul style="font-size:13px;color:#cbd5e1;margin:0;padding-left:18px;">'
            '<li><code>core/parser.py</code> sends only SSIS XML metadata and column schemas on deterministic gaps.</li>'
            '<li><code>verify/datagen.py</code> sends only column types, min/max, null rates, and <code>business_rule</code>s.</li>'
            '<li><code>verify/fixer.py</code> sends only diff mismatch examples and generated PySpark code.</li>'
            '</ul></div>',
            unsafe_allow_html=True,
        )
    with g2:
        cache_files = sorted(Path("cache").glob("*.json")) if Path("cache").exists() else []
        models_used: set[str] = set()
        source_counts: dict[str, int] = {}
        prov_rows_html: list[str] = []
        for cf in cache_files:
            try:
                rec = json.loads(cf.read_text(encoding="utf-8"))
                prov = rec.get("provenance") or {}
                src_tag = str(prov.get("source") or ("live-llm" if rec.get("mode") in ("live", "ollama") else "authored-fixture"))
                mdl = str(prov.get("model") or rec.get("model") or "unknown")
                rec_date = str(prov.get("recorded_date") or rec.get("created_at") or "")[:19]
                schema_title = str((rec.get("json_schema") or {}).get("title") or "completion")
                models_used.add(mdl)
                source_counts[src_tag] = source_counts.get(src_tag, 0) + 1
                prov_rows_html.append(
                    f"<tr><td><code>{_esc(cf.stem[:12])}...</code></td>"
                    f"<td>{_esc(schema_title)}</td>"
                    f"<td><span class='pf-badge {'b-pass' if src_tag == 'live-llm' else 'b-idle'}'>{_esc(src_tag)}</span></td>"
                    f"<td><code>{_esc(mdl)}</code></td>"
                    f"<td>{_esc(rec_date)}</td></tr>"
                )
            except Exception:
                continue
        counts_summary = ", ".join(f"{k}: {v}" for k, v in sorted(source_counts.items())) or "empty"
        st.markdown(
            '<div class="pf-card">'
            '<div style="font-weight:700;color:#fbbf24;margin-bottom:8px;">3. LLM Modes &amp; Offline Replay Guarantee</div>'
            '<ul style="font-size:13px;color:#cbd5e1;margin:0;padding-left:18px;">'
            '<li>Parsing and building are deterministic; the LLM layer (<code>temperature=0</code>) is used only for edge-case proposals and Fixer patches.</li>'
            f'<li>Cached SHA-256 entries on disk: <strong>{len(cache_files)}</strong> (<code>{_esc(counts_summary)}</code>).</li>'
            f'<li>Recorded model identifiers: <code>{_esc(", ".join(sorted(models_used)) or "none")}</code>.</li>'
            '<li><strong>Demo Mode</strong> and <strong>Replay Mode</strong> make <strong>zero external network calls</strong> and require no API key.</li>'
            '</ul></div>',
            unsafe_allow_html=True,
        )
        st.markdown(
            '<div class="pf-card">'
            '<div style="font-weight:700;color:#c084fc;margin-bottom:8px;">4. Compiler vs. Baseline Separation</div>'
            '<ul style="font-size:13px;color:#cbd5e1;margin:0;padding-left:18px;">'
            '<li>Deterministic AST compiler: <code>lxml</code> (SSIS XML) + <code>sqlglot</code> (T-SQL &rarr; Spark &amp; DuckDB).</li>'
            '<li>The Fixer agent is strictly restricted to patching <code>pyspark_code</code>; <code>legacy_sql_by_target</code> is immutable.</li>'
            '</ul></div>',
            unsafe_allow_html=True,
        )
    st.markdown("**Cache Provenance Audit Table (`cache/*.json`)**")
    st.markdown(
        '<table class="pf-table"><thead><tr>'
        '<th>Prompt Hash</th><th>Task Schema</th><th>Source</th><th>Model</th><th>Recorded Date (UTC)</th>'
        f'</tr></thead><tbody>{"".join(prov_rows_html) or "<tr><td colspan=5>No cache entries found.</td></tr>"}</tbody></table>',
        unsafe_allow_html=True,
    )
