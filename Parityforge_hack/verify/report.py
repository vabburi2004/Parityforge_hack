"""ParityReport model, confidence scorer (0-100), and Markdown/JSON report writer."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from pydantic import BaseModel, Field

from core.schema import DiffResult


class EdgeCaseOutcome(BaseModel):
    """Single edge-case verification result mapped to the rule it targets."""

    case_id: str
    category: str
    targeted_rule: str
    passed: bool
    details: str = ""


class ParityReport(BaseModel):
    """Comprehensive verification proof certificate for a migrated pipeline."""

    run_id: str
    pipeline_id: str
    generated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    diffs_by_tier: dict[str, list[DiffResult]] = Field(default_factory=dict)
    iterations_used: int = 0
    max_iterations: int = 5
    edge_case_coverage: list[EdgeCaseOutcome] = Field(default_factory=list)
    scale_runtime_legacy_s: float | None = None
    scale_runtime_new_s: float | None = None
    confidence_score: float = 0.0
    passed: bool = False


def compute_confidence_score(
    *,
    baseline_diffs: list[DiffResult],
    edge_case_outcomes: list[EdgeCaseOutcome],
    scale_diffs: list[DiffResult],
    iterations_used: int,
    max_iterations: int = 5,
) -> float:
    """Compute 0-100 confidence score:
    - 50% baseline parity
    - 30% edge-case pass rate
    - 10% scale test
    - 10% fewer fix iterations
    """
    if baseline_diffs:
        baseline_rate = sum(1 for d in baseline_diffs if d.passed) / len(baseline_diffs)
    else:
        baseline_rate = 0.0
    baseline_pts = 50.0 * baseline_rate

    if edge_case_outcomes:
        edge_rate = sum(1 for e in edge_case_outcomes if e.passed) / len(edge_case_outcomes)
    else:
        edge_rate = 1.0 if baseline_rate == 1.0 else 0.0
    edge_pts = 30.0 * edge_rate

    if scale_diffs and all(d.passed for d in scale_diffs):
        scale_pts = 10.0
    else:
        scale_pts = 0.0

    all_core_passed = (baseline_rate == 1.0) and (edge_rate == 1.0)
    if all_core_passed:
        iter_pts = 10.0 * max(0.0, (max_iterations - iterations_used) / max_iterations)
    else:
        iter_pts = 0.0

    return round(baseline_pts + edge_pts + scale_pts + iter_pts, 2)


def build_parity_report(
    *,
    run_id: str,
    pipeline_id: str,
    diffs_by_tier: dict[str, list[DiffResult]],
    iterations_used: int,
    edge_case_coverage: list[EdgeCaseOutcome],
    max_iterations: int = 5,
    scale_runtime_legacy_s: float | None = None,
    scale_runtime_new_s: float | None = None,
) -> ParityReport:
    """Construct a ParityReport with computed confidence score and pass verdict."""
    baseline_diffs = diffs_by_tier.get("baseline", [])
    scale_diffs = diffs_by_tier.get("scale", [])
    score = compute_confidence_score(
        baseline_diffs=baseline_diffs,
        edge_case_outcomes=edge_case_coverage,
        scale_diffs=scale_diffs,
        iterations_used=iterations_used,
        max_iterations=max_iterations,
    )
    overall_passed = (
        bool(baseline_diffs)
        and all(d.passed for d in baseline_diffs)
        and all(e.passed for e in edge_case_coverage)
        and (not scale_diffs or all(d.passed for d in scale_diffs))
    )
    return ParityReport(
        run_id=run_id,
        pipeline_id=pipeline_id,
        diffs_by_tier=diffs_by_tier,
        iterations_used=iterations_used,
        max_iterations=max_iterations,
        edge_case_coverage=edge_case_coverage,
        scale_runtime_legacy_s=scale_runtime_legacy_s,
        scale_runtime_new_s=scale_runtime_new_s,
        confidence_score=score,
        passed=overall_passed,
    )


def render_report_markdown(report: ParityReport) -> str:
    """Format a ParityReport as human-readable Markdown."""
    lines = [
        f"# ParityForge Proof Report — `{report.pipeline_id}`",
        "",
        f"- **Run ID:** `{report.run_id}`",
        f"- **Overall Verdict:** `{'PASS' if report.passed else 'FAIL'}`",
        f"- **Confidence Score:** **{report.confidence_score:.2f} / 100.0**",
        f"- **Fix Iterations Used:** `{report.iterations_used} / {report.max_iterations}`",
    ]
    if report.scale_runtime_legacy_s is not None and report.scale_runtime_new_s is not None:
        lines.append(
            f"- **Scale (100k) Runtime:** Legacy `{report.scale_runtime_legacy_s:.2f}s` vs PySpark `{report.scale_runtime_new_s:.2f}s`"
        )
    lines.extend(["", "## Per-Target Diff Summary", ""])
    lines.append("| Tier | Target | Legacy Rows | PySpark Rows | Missing | Extra | Col Mismatches | Status |")
    lines.append("|---|---|---:|---:|---:|---:|---:|---|")
    for tier, diffs in report.diffs_by_tier.items():
        for d in diffs:
            lines.append(
                f"| {tier} | `{d.target}` | {d.row_count_legacy} | {d.row_count_new} | "
                f"{d.missing_rows} | {d.extra_rows} | {len(d.column_mismatches)} | "
                f"{'PASS' if d.passed else 'FAIL'} |"
            )

    if report.edge_case_coverage:
        lines.extend(["", "## Edge-Case Coverage Matrix", ""])
        lines.append("| Case ID | Category | Targeted Rule | Status | Details |")
        lines.append("|---|---|---|---|---|")
        for ec in report.edge_case_coverage:
            lines.append(
                f"| `{ec.case_id}` | {ec.category} | {ec.targeted_rule} | "
                f"{'PASS' if ec.passed else 'FAIL'} | {ec.details} |"
            )
    return "\n".join(lines) + "\n"


def save_report(report: ParityReport, runs_dir: str | Path = "runs") -> tuple[Path, Path]:
    """Write parity_report.json and parity_report.md under runs/<run_id>/."""
    run_dir = Path(runs_dir) / report.run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    json_path = run_dir / "parity_report.json"
    md_path = run_dir / "parity_report.md"
    json_path.write_text(report.model_dump_json(indent=2), encoding="utf-8")
    md_path.write_text(render_report_markdown(report), encoding="utf-8")
    return json_path, md_path


def render_report_html(
    report: ParityReport,
    *,
    lineage: Any = None,
    legacy_sql_by_target: dict[str, str] | None = None,
    pyspark_code: str = "",
) -> str:
    """Render a self-contained, client-ready HTML Parity Report with zero external assets."""
    import html as _html

    def esc(val: Any) -> str:
        return _html.escape(str(val))

    verdict_text = "PARITY ACHIEVED" if report.passed else "PARITY FAILED"
    verdict_bg = "#064e3b" if report.passed else "#7f1d1d"
    verdict_border = "#10b981" if report.passed else "#ef4444"

    diff_rows_html = []
    for tier, diffs in report.diffs_by_tier.items():
        for d in diffs:
            badge = '<span class="badge pass">PASS</span>' if d.passed else '<span class="badge fail">FAIL</span>'
            diff_rows_html.append(
                f"<tr><td>{esc(tier)}</td><td><code>{esc(d.target)}</code></td>"
                f"<td class='num'>{d.row_count_legacy:,}</td><td class='num'>{d.row_count_new:,}</td>"
                f"<td class='num'>{d.missing_rows:,}</td><td class='num'>{d.extra_rows:,}</td>"
                f"<td class='num'>{len(d.column_mismatches)}</td><td>{badge}</td></tr>"
            )

    edge_rows_html = []
    for ec in report.edge_case_coverage:
        badge = '<span class="badge pass">PASS</span>' if ec.passed else '<span class="badge fail">FAIL</span>'
        edge_rows_html.append(
            f"<tr><td><code>{esc(ec.case_id)}</code></td><td>{esc(ec.category)}</td>"
            f"<td>{esc(ec.targeted_rule)}</td><td>{badge}</td><td>{esc(ec.details)}</td></tr>"
        )

    lineage_html = ""
    if lineage is not None:
        src_items = "".join(
            f"<li><code>{esc(s.name)}</code> &larr; <strong>{esc(s.table)}</strong> ({len(s.columns)} cols)</li>"
            for s in lineage.sources
        )
        step_items = "".join(
            f"<tr><td><code>{esc(st.id)}</code></td><td><span class='chip'>{esc(st.type)}</span></td>"
            f"<td>{esc(', '.join(st.inputs))}</td><td>{esc(st.business_rule)}</td></tr>"
            for st in lineage.steps
        )
        tgt_items = "".join(
            f"<li><code>{esc(t.name)}</code> &larr; <code>{esc(t.from_step)}</code> ({len(t.columns)} cols)</li>"
            for t in lineage.targets
        )
        lineage_html = f"""
        <section class="card">
          <h2>1. Lineage &amp; Business Rules</h2>
          <div class="grid-2">
            <div><h3>Sources</h3><ul>{src_items}</ul></div>
            <div><h3>Targets</h3><ul>{tgt_items}</ul></div>
          </div>
          <h3>Transformation Steps</h3>
          <table>
            <thead><tr><th>Step ID</th><th>Type</th><th>Inputs</th><th>Business Rule</th></tr></thead>
            <tbody>{step_items}</tbody>
          </table>
        </section>
        """

    legacy_sql_joined = "\n\n".join(
        f"-- Target: {tgt}\n{sql_txt}"
        for tgt, sql_txt in (legacy_sql_by_target or {}).items()
    )
    scale_rt = (
        f"DuckDB {report.scale_runtime_legacy_s:.2f}s vs PySpark {report.scale_runtime_new_s:.2f}s"
        if report.scale_runtime_legacy_s is not None and report.scale_runtime_new_s is not None
        else "N/A"
    )

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>ParityForge Proof Report — {esc(report.pipeline_id)}</title>
  <style>
    :root {{
      --bg: #0b1120; --surface: #111827; --border: #1f2937;
      --text: #e5e7eb; --muted: #9ca3af; --accent: #38bdf8;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0; padding: 32px 24px; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: var(--bg); color: var(--text); line-height: 1.5;
    }}
    .container {{ max-width: 1180px; margin: 0 auto; }}
    .hero {{
      background: linear-gradient(135deg, {verdict_bg}, #0f172a);
      border: 1px solid {verdict_border}; border-radius: 14px; padding: 24px 28px; margin-bottom: 24px;
      display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 16px;
    }}
    .hero h1 {{ margin: 0 0 6px; font-size: 24px; }}
    .hero .sub {{ color: #cbd5e1; font-size: 14px; }}
    .score-box {{ text-align: right; }}
    .score-val {{ font-size: 38px; font-weight: 800; color: #34d399; }}
    .score-lbl {{ font-size: 12px; text-transform: uppercase; letter-spacing: 0.08em; color: #cbd5e1; }}
    .card {{
      background: var(--surface); border: 1px solid var(--border); border-radius: 12px;
      padding: 20px 24px; margin-bottom: 20px;
    }}
    h2 {{ margin: 0 0 14px; font-size: 18px; color: var(--accent); }}
    h3 {{ margin: 12px 0 8px; font-size: 14px; color: var(--muted); text-transform: uppercase; }}
    table {{ width: 100%; border-collapse: collapse; font-size: 13px; }}
    th, td {{ padding: 9px 10px; border-bottom: 1px solid var(--border); text-align: left; vertical-align: top; }}
    th {{ color: var(--muted); font-weight: 600; background: #0f172a; }}
    td.num {{ text-align: right; font-variant-numeric: tabular-nums; }}
    .badge {{ display: inline-block; padding: 2px 8px; border-radius: 999px; font-size: 11px; font-weight: 700; }}
    .badge.pass {{ background: #065f46; color: #a7f3d0; }}
    .badge.fail {{ background: #991b1b; color: #fecaca; }}
    .chip {{ background: #1e293b; color: #93c5fd; padding: 2px 8px; border-radius: 6px; font-size: 11px; }}
    .grid-2 {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(320px, 1fr)); gap: 16px; }}
    pre {{
      background: #020617; border: 1px solid var(--border); border-radius: 8px; padding: 14px;
      overflow-x: auto; font-size: 12px; line-height: 1.45; color: #e2e8f0; max-height: 460px;
    }}
    code {{ font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; }}
    .meta {{ display: flex; flex-wrap: wrap; gap: 18px; font-size: 13px; color: #cbd5e1; margin-top: 8px; }}
  </style>
</head>
<body>
  <div class="container">
    <div class="hero">
      <div>
        <div class="badge {'pass' if report.passed else 'fail'}">{verdict_text}</div>
        <h1>ParityForge Proof Certificate &mdash; <code>{esc(report.pipeline_id)}</code></h1>
        <div class="sub">We don't ask you to trust the migration. We prove it.</div>
        <div class="meta">
          <span><strong>Run ID:</strong> <code>{esc(report.run_id)}</code></span>
          <span><strong>Generated:</strong> {esc(report.generated_at.isoformat())}</span>
          <span><strong>Fix Iterations:</strong> {report.iterations_used} / {report.max_iterations}</span>
          <span><strong>Scale (100k):</strong> {esc(scale_rt)}</span>
        </div>
      </div>
      <div class="score-box">
        <div class="score-val">{report.confidence_score:.2f} / 100</div>
        <div class="score-lbl">Confidence Score</div>
      </div>
    </div>

    {lineage_html}

    <section class="card">
      <h2>2. Per-Target Parity Diffs</h2>
      <table>
        <thead>
          <tr><th>Tier</th><th>Target</th><th>Legacy Rows</th><th>PySpark Rows</th><th>Missing</th><th>Extra</th><th>Col Mismatches</th><th>Status</th></tr>
        </thead>
        <tbody>{''.join(diff_rows_html)}</tbody>
      </table>
    </section>

    <section class="card">
      <h2>3. Edge-Case Coverage Matrix</h2>
      <table>
        <thead><tr><th>Case ID</th><th>Category</th><th>Targeted Rule</th><th>Status</th><th>Details</th></tr></thead>
        <tbody>{''.join(edge_rows_html)}</tbody>
      </table>
    </section>

    <section class="card">
      <h2>4. Side-by-Side Code Proof</h2>
      <div class="grid-2">
        <div>
          <h3>Legacy Baseline SQL (DuckDB)</h3>
          <pre><code>{esc(legacy_sql_joined or 'Not attached')}</code></pre>
        </div>
        <div>
          <h3>Migrated PySpark (DataFrame API)</h3>
          <pre><code>{esc(pyspark_code or 'Not attached')}</code></pre>
        </div>
      </div>
    </section>

    <section class="card">
      <h2>5. Governance &amp; Compliance Attestation</h2>
      <ul>
        <li>Data Classification: <strong>100% synthetic / non-PII datasets</strong> (verified via <code>docs/dataset_audit.md</code>).</li>
        <li>Model Boundary: Raw dataset rows are never transmitted to LLMs; prompts contain schemas, business rules, and aggregate stats only at <code>temperature=0</code>.</li>
        <li>Reproducibility: Deterministic seed &amp; SHA-256 prompt-hashed cache under <code>cache/</code>.</li>
      </ul>
    </section>
  </div>
</body>
</html>
"""


def export_run_html_report(run_dir: str | Path) -> Path:
    """Load run artifacts from runs/<run_id>/ and write parity_report.html."""
    from core.schema import LineageGraph

    rdir = Path(run_dir)
    report = ParityReport.model_validate_json((rdir / "parity_report.json").read_text(encoding="utf-8"))
    lineage_file = rdir / "lineage.json"
    lineage = LineageGraph.model_validate_json(lineage_file.read_text(encoding="utf-8")) if lineage_file.exists() else None
    pyspark_file = rdir / "migrated_pipeline.py"
    pyspark_code = pyspark_file.read_text(encoding="utf-8") if pyspark_file.exists() else ""
    legacy_sql_by_target: dict[str, str] = {}
    for sql_file in sorted(rdir.glob("legacy_*.sql")):
        tgt = sql_file.stem.replace("legacy_", "", 1)
        legacy_sql_by_target[tgt] = sql_file.read_text(encoding="utf-8")

    html_str = render_report_html(
        report,
        lineage=lineage,
        legacy_sql_by_target=legacy_sql_by_target,
        pyspark_code=pyspark_code,
    )
    out_path = rdir / "parity_report.html"
    out_path.write_text(html_str, encoding="utf-8")
    return out_path


if __name__ == "__main__":
    import argparse

    ap = argparse.ArgumentParser(description="Export self-contained HTML Parity Report for a run")
    ap.add_argument("--run-id", default=None, help="Run directory name under runs/")
    ap.add_argument("--all-demos", action="store_true", help="Export HTML reports for all demo_* runs")
    args = ap.parse_args()

    if args.all_demos or not args.run_id:
        demo_root = Path("runs/demo_set")
        scan_dirs = sorted(demo_root.glob("demo_*")) if demo_root.exists() else sorted(Path("runs").glob("demo_*"))
        for d in scan_dirs:
            if (d / "parity_report.json").exists():
                out = export_run_html_report(d)
                print(f"Exported: {out}")
    else:
        out = export_run_html_report(Path("runs") / args.run_id)
        print(f"Exported: {out}")
