"""Unit tests for verify.report ParityReport and 0-100 confidence scoring."""

from __future__ import annotations

from pathlib import Path

from core.schema import DiffResult
from verify.report import (
    EdgeCaseOutcome,
    build_parity_report,
    compute_confidence_score,
    render_report_markdown,
    save_report,
)


def _ok_diff(target: str = "t1") -> DiffResult:
    return DiffResult(
        target=target,
        row_count_legacy=10,
        row_count_new=10,
        missing_rows=0,
        extra_rows=0,
        column_mismatches=[],
        passed=True,
    )


def _fail_diff(target: str = "t1") -> DiffResult:
    return DiffResult(
        target=target,
        row_count_legacy=10,
        row_count_new=9,
        missing_rows=1,
        extra_rows=0,
        column_mismatches=[],
        passed=False,
    )


def test_confidence_score_weights() -> None:
    edges_all_pass = [EdgeCaseOutcome(case_id="e1", category="null", targeted_rule="r", passed=True)]
    # Perfect 0 iterations: 50 + 30 + 10 + 10 = 100
    assert (
        compute_confidence_score(
            baseline_diffs=[_ok_diff()],
            edge_case_outcomes=edges_all_pass,
            scale_diffs=[_ok_diff()],
            iterations_used=0,
        )
        == 100.0
    )
    # 1 fix iteration: 50 + 30 + 10 + 8 = 98
    assert (
        compute_confidence_score(
            baseline_diffs=[_ok_diff()],
            edge_case_outcomes=edges_all_pass,
            scale_diffs=[_ok_diff()],
            iterations_used=1,
        )
        == 98.0
    )
    # Half edge cases pass, no scale, baseline fails -> 0 + 15 + 0 + 0 = 15
    edges_half = [
        EdgeCaseOutcome(case_id="e1", category="null", targeted_rule="r1", passed=True),
        EdgeCaseOutcome(case_id="e2", category="null", targeted_rule="r2", passed=False),
    ]
    assert (
        compute_confidence_score(
            baseline_diffs=[_fail_diff()],
            edge_case_outcomes=edges_half,
            scale_diffs=[],
            iterations_used=2,
        )
        == 15.0
    )


def test_save_and_render_report(tmp_path: Path) -> None:
    report = build_parity_report(
        run_id="rep_01",
        pipeline_id="pipeline_b_account_risk_scd2",
        diffs_by_tier={
            "baseline": [_ok_diff("dim_account_risk_scd2")],
            "edge_cases": [_ok_diff("dim_account_risk_scd2")],
            "scale": [_ok_diff("dim_account_risk_scd2")],
        },
        iterations_used=1,
        edge_case_coverage=[
            EdgeCaseOutcome(
                case_id="B_SCD2_REVERTED_STATE",
                category="scd2_reinsert",
                targeted_rule="LOW->HIGH->LOW creates 3 versions",
                passed=True,
                details="Exact parity",
            )
        ],
        scale_runtime_legacy_s=1.2,
        scale_runtime_new_s=8.4,
    )
    assert report.confidence_score == 98.0
    assert report.passed is True

    jp, mp = save_report(report, runs_dir=tmp_path)
    assert jp.exists()
    assert mp.exists()
    md = render_report_markdown(report)
    assert "98.00 / 100.0" in md
    assert "B_SCD2_REVERTED_STATE" in md
