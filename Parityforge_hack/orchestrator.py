"""End-to-end ParityForge orchestrator: Parser -> Builder -> Tester -> Fixer -> Report."""

from __future__ import annotations

import argparse
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from app.events import emit_event
from core.builder import build_migration
from core.parser import parse_pipeline
from core.schema import DiffResult, MigrationResult
from verify.datagen import generate_test_data
from verify.differ import diff_records
from verify.fixer import repair_migration
from verify.report import (
    EdgeCaseOutcome,
    ParityReport,
    build_parity_report,
    render_report_markdown,
    save_report,
)
from verify.runner import EngineRunResult, run_duckdb_baseline, run_pyspark_migration

PIPELINE_REGISTRY: dict[str, dict[str, Any]] = {
    "pipeline_a_fraud_enrichment": {
        "dir": Path("pipelines/pipeline_a_fraud_enrichment"),
        "keys": {"fact_enriched_transactions": ["transaction_id"]},
    },
    "pipeline_b_account_risk_scd2": {
        "dir": Path("pipelines/pipeline_b_account_risk_scd2"),
        "keys": {"dim_account_risk_scd2": ["account_id", "version_seq"]},
    },
    "pipeline_c_merchant_tier_agg": {
        "dir": Path("pipelines/pipeline_c_merchant_tier_agg"),
        "keys": {
            "agg_merchant_monthly_settlement": [
                "year",
                "month",
                "merchant_category",
                "customer_match_status",
            ]
        },
    },
}


def resolve_pipeline_key(name: str) -> str:
    """Resolve short aliases ('a', 'pipeline_a', full folder name) to canonical pipeline key."""
    norm = name.strip().lower()
    if norm in PIPELINE_REGISTRY:
        return norm
    aliases = {
        "a": "pipeline_a_fraud_enrichment",
        "pipeline_a": "pipeline_a_fraud_enrichment",
        "b": "pipeline_b_account_risk_scd2",
        "pipeline_b": "pipeline_b_account_risk_scd2",
        "c": "pipeline_c_merchant_tier_agg",
        "pipeline_c": "pipeline_c_merchant_tier_agg",
    }
    if norm in aliases:
        return aliases[norm]
    for k in PIPELINE_REGISTRY:
        if norm in k:
            return k
    raise ValueError(f"Unknown pipeline '{name}'. Valid: {sorted(PIPELINE_REGISTRY)}")


def _evaluate_edge_case_coverage(
    manifest: dict[str, Any],
    edge_diffs: list[DiffResult],
    spark_edge_passed: bool,
) -> list[EdgeCaseOutcome]:
    """Map tier diff result back to every registered edge case in manifest.json."""
    all_passed = spark_edge_passed and all(d.passed for d in edge_diffs)
    mismatch_summary = "; ".join(
        f"{d.target}: missing={d.missing_rows}, extra={d.extra_rows}, col_diffs={len(d.column_mismatches)}"
        for d in edge_diffs
        if not d.passed
    )
    outcomes: list[EdgeCaseOutcome] = []
    for ec in manifest.get("edge_cases", []):
        outcomes.append(
            EdgeCaseOutcome(
                case_id=ec["case_id"],
                category=ec["category"],
                targeted_rule=ec["targeted_rule"],
                passed=all_passed,
                details="Exact parity" if all_passed else (mismatch_summary or "Execution failed"),
            )
        )
    return outcomes


def run_end_to_end(
    pipeline_name: str,
    *,
    mode: str = "replay",
    run_id: str | None = None,
    runs_dir: str | Path = "runs",
    cache_dir: str | Path = "cache",
    seed: int = 42,
    scale_rows: int = 100_000,
    tolerance: float = 0.0,
    max_iterations: int = 5,
    migration_override: MigrationResult | None = None,
) -> ParityReport:
    """Execute Parser -> Builder -> Tester -> Fixer -> Report for a pipeline."""
    canon = resolve_pipeline_key(pipeline_name)
    cfg = PIPELINE_REGISTRY[canon]
    pdir: Path = cfg["dir"]
    keys_by_target: dict[str, list[str]] = cfg["keys"]

    rid = run_id or f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{canon}_{uuid.uuid4().hex[:6]}"
    run_root = Path(runs_dir) / rid
    run_root.mkdir(parents=True, exist_ok=True)
    events_file = run_root / "events.jsonl"
    if events_file.exists():
        events_file.unlink()

    emit_event(
        rid,
        "system",
        "start",
        f"Starting ParityForge end-to-end verification for {canon} (mode={mode})",
        {"pipeline": canon, "mode": mode, "seed": seed, "scale_rows": scale_rows},
        runs_dir=runs_dir,
    )

    # 1. Parser
    graph, mermaid = parse_pipeline(
        pdir, run_id=rid, runs_dir=runs_dir, llm_mode=mode, cache_dir=cache_dir
    )
    (run_root / "lineage.json").write_text(graph.model_dump_json(indent=2), encoding="utf-8")
    (run_root / "lineage.mmd").write_text(mermaid, encoding="utf-8")

    # 2. Builder (or injected flawed MigrationResult for seeded-flaw demos)
    migration = migration_override or build_migration(
        graph, run_id=rid, runs_dir=runs_dir, llm_mode=mode, cache_dir=cache_dir
    )

    # 3. Tester: 3-tier Parquet generation
    manifest = generate_test_data(
        graph,
        rid,
        runs_dir=runs_dir,
        seed=seed,
        scale_rows=scale_rows,
        llm_mode=mode,
        cache_dir=cache_dir,
    )

    parquet_paths_by_tier: dict[str, dict[str, Path]] = {
        tier: {src_name: Path(info["parquet_path"]) for src_name, info in srcs.items()}
        for tier, srcs in manifest["tiers"].items()
    }

    # Execute baseline + edge_cases first (scale runs after Fixer confirms correctness!)
    legacy_runs: dict[str, EngineRunResult] = {}
    spark_runs: dict[str, EngineRunResult] = {}
    diffs_by_tier: dict[str, list[DiffResult]] = {}

    for tier in ("edge_cases", "baseline"):
        pq_map = parquet_paths_by_tier[tier]
        leg = run_duckdb_baseline(migration.legacy_sql_by_target, graph.sources, pq_map)
        spk = run_pyspark_migration(migration.pyspark_code, pq_map)
        legacy_runs[tier] = leg
        spark_runs[tier] = spk

        tier_diffs: list[DiffResult] = []
        for tgt in migration.legacy_sql_by_target:
            leg_rows = leg.rows_by_target.get(tgt, []) if leg.passed else []
            spk_rows = spk.rows_by_target.get(tgt, []) if spk.passed else []
            d = diff_records(
                tgt,
                leg_rows,
                spk_rows,
                key_columns=keys_by_target.get(tgt),
                tolerance=tolerance,
            )
            if not leg.passed or not spk.passed:
                d.passed = False
            tier_diffs.append(d)
        diffs_by_tier[tier] = tier_diffs

    initial_ok = all(d.passed for ds in diffs_by_tier.values() for d in ds)
    emit_event(
        rid,
        "tester",
        "success" if initial_ok else "fail",
        f"Initial verification on edge_cases + baseline: {'PASS' if initial_ok else 'MISMATCH DETECTED'}",
        {
            "baseline_passed": all(d.passed for d in diffs_by_tier["baseline"]),
            "edge_cases_passed": all(d.passed for d in diffs_by_tier["edge_cases"]),
        },
        runs_dir=runs_dir,
    )

    # 4. Fixer loop (if needed)
    fixer_res = repair_migration(
        graph=graph,
        migration=migration,
        legacy_runs_by_tier=legacy_runs,
        spark_runs_by_tier=spark_runs,
        diffs_by_tier=diffs_by_tier,
        parquet_paths_by_tier=parquet_paths_by_tier,
        key_columns_by_target=keys_by_target,
        run_id=rid,
        runs_dir=runs_dir,
        max_iterations=max_iterations,
        tolerance=tolerance,
        llm_mode=mode,
        cache_dir=cache_dir,
    )
    final_migration = fixer_res.migration
    diffs_by_tier = fixer_res.diffs_by_tier
    spark_runs = fixer_res.spark_runs_by_tier

    # Save final PySpark & DuckDB SQL artifacts
    (run_root / "migrated_pipeline.py").write_text(final_migration.pyspark_code, encoding="utf-8")
    for tgt, sql_txt in final_migration.legacy_sql_by_target.items():
        (run_root / f"legacy_{tgt}.sql").write_text(sql_txt, encoding="utf-8")

    # 5. Scale tier verification (100k rows)
    scale_pq = parquet_paths_by_tier["scale"]
    leg_scale = run_duckdb_baseline(final_migration.legacy_sql_by_target, graph.sources, scale_pq, timeout_s=240)
    spk_scale = run_pyspark_migration(final_migration.pyspark_code, scale_pq, timeout_s=300)
    scale_diffs: list[DiffResult] = []
    for tgt in final_migration.legacy_sql_by_target:
        leg_rows = leg_scale.rows_by_target.get(tgt, []) if leg_scale.passed else []
        spk_rows = spk_scale.rows_by_target.get(tgt, []) if spk_scale.passed else []
        d = diff_records(
            tgt,
            leg_rows,
            spk_rows,
            key_columns=keys_by_target.get(tgt),
            tolerance=tolerance,
        )
        if not leg_scale.passed or not spk_scale.passed:
            d.passed = False
        scale_diffs.append(d)
    diffs_by_tier["scale"] = scale_diffs

    edge_coverage = _evaluate_edge_case_coverage(
        manifest, diffs_by_tier["edge_cases"], spark_runs["edge_cases"].passed
    )
    report = build_parity_report(
        run_id=rid,
        pipeline_id=canon,
        diffs_by_tier=diffs_by_tier,
        iterations_used=fixer_res.iterations_used,
        edge_case_coverage=edge_coverage,
        max_iterations=max_iterations,
        scale_runtime_legacy_s=leg_scale.runtime_s,
        scale_runtime_new_s=spk_scale.runtime_s,
    )
    save_report(report, runs_dir=runs_dir)

    emit_event(
        rid,
        "system",
        "success" if report.passed else "fail",
        f"Run {rid} complete: confidence={report.confidence_score}/100, passed={report.passed}",
        {"confidence_score": report.confidence_score, "passed": report.passed},
        runs_dir=runs_dir,
    )
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="ParityForge End-to-End Orchestrator")
    parser.add_argument("--pipeline", required=True, help="Pipeline name or alias (a, b, c, or full name)")
    parser.add_argument("--mode", default="replay", choices=["live", "ollama", "replay"], help="LLM gateway mode")
    parser.add_argument("--run-id", default=None, help="Optional explicit run_id")
    parser.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed")
    parser.add_argument("--scale-rows", type=int, default=100_000, help="Row count for scale tier")
    parser.add_argument("--seeded-flaw", action="store_true", help="Inject a deliberate migration flaw to demo Fixer auto-repair")
    args = parser.parse_args()

    migration_override = None
    if args.seeded_flaw:
        from verify.seeded_flaws import inject_seeded_flaw

        canon = resolve_pipeline_key(args.pipeline)
        g, _ = parse_pipeline(PIPELINE_REGISTRY[canon]["dir"], llm_mode=args.mode)
        clean_mig = build_migration(g, llm_mode=args.mode)
        migration_override, flaw_desc = inject_seeded_flaw(canon, clean_mig)
        print(f"[Seeded Flaw Injected] {flaw_desc}")

    report = run_end_to_end(
        args.pipeline,
        mode=args.mode,
        run_id=args.run_id,
        seed=args.seed,
        scale_rows=args.scale_rows,
        migration_override=migration_override,
    )
    print(render_report_markdown(report))


if __name__ == "__main__":
    main()
