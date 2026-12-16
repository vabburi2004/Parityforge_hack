"""End-to-end DuckDB vs PySpark execution & seeded-flaw Fixer repair tests."""

from __future__ import annotations

from pathlib import Path

import pytest

from app.events import read_events
from core.builder import build_migration
from core.parser import parse_pipeline
from orchestrator import PIPELINE_REGISTRY, run_end_to_end
from verify.seeded_flaws import inject_seeded_flaw


@pytest.mark.parametrize(
    "pipeline_name",
    [
        "pipeline_a_fraud_enrichment",
        "pipeline_b_account_risk_scd2",
        "pipeline_c_merchant_tier_agg",
    ],
)
def test_end_to_end_clean_parity_replay_mode(tmp_path: Path, pipeline_name: str) -> None:
    report = run_end_to_end(
        pipeline_name,
        mode="replay",
        run_id=f"clean_{pipeline_name}",
        runs_dir=tmp_path,
        cache_dir="cache",
        seed=42,
        scale_rows=1000,
    )
    assert report.passed is True
    assert report.iterations_used == 0
    assert report.confidence_score == 100.0
    assert all(d.passed for ds in report.diffs_by_tier.values() for d in ds)


@pytest.mark.parametrize(
    "pipeline_name",
    [
        "pipeline_a_fraud_enrichment",
        "pipeline_b_account_risk_scd2",
        "pipeline_c_merchant_tier_agg",
    ],
)
def test_seeded_flaw_caught_and_repaired_in_replay_mode(tmp_path: Path, pipeline_name: str) -> None:
    cfg = PIPELINE_REGISTRY[pipeline_name]
    graph, _ = parse_pipeline(cfg["dir"])
    clean_mig = build_migration(graph)
    flawed_mig, _ = inject_seeded_flaw(pipeline_name, clean_mig)

    rid = f"flaw_{pipeline_name}"
    report = run_end_to_end(
        pipeline_name,
        mode="replay",
        run_id=rid,
        runs_dir=tmp_path,
        cache_dir="cache",
        seed=42,
        scale_rows=1000,
        migration_override=flawed_mig,
    )

    assert report.passed is True
    assert report.iterations_used == 1
    assert report.confidence_score == 98.0

    # Legacy baseline must remain completely untouched
    target_name = next(iter(clean_mig.legacy_sql_by_target))
    saved_legacy = (tmp_path / rid / f"legacy_{target_name}.sql").read_text(encoding="utf-8")
    assert saved_legacy == clean_mig.legacy_sql_by_target[target_name]

    # Verify Tester caught failure and Fixer logged hypothesis + patch + pass
    events = read_events(rid, runs_dir=tmp_path)
    assert any(e.agent == "tester" and e.status == "fail" for e in events)
    fixer_progress = [e for e in events if e.agent == "fixer" and e.status == "progress"]
    assert len(fixer_progress) == 1
    assert fixer_progress[0].payload.get("passed") is True
    assert "hypothesis" in fixer_progress[0].payload
    assert any(e.agent == "fixer" and e.status == "success" for e in events)
