"""Fixer agent: automated LLM-assisted minimal patch loop for PySpark parity failures."""

from __future__ import annotations

import ast
import json
import re
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field

from app.events import emit_event
from core.llm import CacheMissError, LLMError, complete, get_cache_entry
from core.schema import DiffResult, LineageGraph, MigrationResult, StepNode
from verify.differ import diff_records
from verify.runner import EngineRunResult, run_pyspark_migration


class FixProposal(BaseModel):
    """Structured minimal patch proposal returned by the Fixer LLM."""

    hypothesis: str
    target_fragment: str
    replacement_fragment: str
    explanation: str = ""


class FixIterationRecord(BaseModel):
    """Audit record for a single Fixer iteration."""

    iteration: int
    failing_step_id: str
    hypothesis: str
    patch_applied: bool
    passed: bool
    summary: str


class FixerResult(BaseModel):
    """Final output of the Fixer agent loop."""

    migration: MigrationResult
    diffs_by_tier: dict[str, list[DiffResult]]
    spark_runs_by_tier: dict[str, EngineRunResult]
    iterations_used: int
    passed: bool
    history: list[FixIterationRecord] = Field(default_factory=list)


def _locate_failing_step(
    graph: LineageGraph,
    diffs_by_tier: dict[str, list[DiffResult]],
    spark_error: str | None,
) -> StepNode:
    """Identify the most likely failing StepNode from traceback or mismatched columns."""
    if spark_error:
        for step in graph.steps:
            if f"step_{step.id}" in spark_error:
                return step

    mismatched_cols: set[str] = set()
    for tier_diffs in diffs_by_tier.values():
        for d in tier_diffs:
            for cm in d.column_mismatches:
                mismatched_cols.add(cm.column.lower())

    # Prefer the earliest step whose SQL defines/references a mismatched column
    if mismatched_cols:
        for step in graph.steps:
            sql_lower = step.sql.lower()
            if any(re.search(rf"\b{re.escape(col)}\b", sql_lower) for col in mismatched_cols):
                # Prefer step that introduces/aliases the column (`AS col`)
                if any(re.search(rf"\bas\s+{re.escape(col)}\b", sql_lower) for col in mismatched_cols):
                    return step
        for step in reversed(graph.steps):
            sql_lower = step.sql.lower()
            if any(re.search(rf"\b{re.escape(col)}\b", sql_lower) for col in mismatched_cols):
                return step

    # If row count mismatch only, check filter/join/scd2 steps first
    for step in graph.steps:
        if step.type in ("filter", "join", "scd2"):
            return step
    return graph.steps[-1]


def _apply_patch(code: str, proposal: FixProposal) -> str | None:
    """Apply minimal patch fragment to migrated PySpark code and validate Python syntax."""
    if not proposal.target_fragment or proposal.target_fragment not in code:
        return None
    patched = code.replace(proposal.target_fragment, proposal.replacement_fragment, 1)
    try:
        ast.parse(patched)
    except SyntaxError:
        return None
    return patched


def _collect_failure_evidence(
    diffs_by_tier: dict[str, list[DiffResult]],
    spark_runs: dict[str, EngineRunResult],
) -> dict[str, Any]:
    evidence: dict[str, Any] = {"errors": {}, "diffs": {}}
    for tier, sr in spark_runs.items():
        if not sr.passed and sr.error:
            evidence["errors"][tier] = sr.error[-1500:]
    for tier, diffs in diffs_by_tier.items():
        failing = [d.model_dump() for d in diffs if not d.passed]
        if failing:
            evidence["diffs"][tier] = failing
    return evidence


def repair_migration(
    *,
    graph: LineageGraph,
    migration: MigrationResult,
    legacy_runs_by_tier: dict[str, EngineRunResult],
    spark_runs_by_tier: dict[str, EngineRunResult],
    diffs_by_tier: dict[str, list[DiffResult]],
    parquet_paths_by_tier: dict[str, dict[str, Path]],
    key_columns_by_target: dict[str, list[str]],
    run_id: str,
    runs_dir: str | Path = "runs",
    max_iterations: int = 5,
    tolerance: float = 0.0,
    llm_mode: str | None = None,
    cache_dir: str | Path = "cache",
) -> FixerResult:
    """Iteratively repair PySpark code on parity failures (max 5 iterations, early stop on pass).

    Only ever modifies `migration.pyspark_code`, never `migration.legacy_sql_by_target`.
    """
    current_code = migration.pyspark_code
    current_diffs = dict(diffs_by_tier)
    current_spark_runs = dict(spark_runs_by_tier)
    history: list[FixIterationRecord] = []

    def _all_passed(d_map: dict[str, list[DiffResult]], s_map: dict[str, EngineRunResult]) -> bool:
        return (
            all(sr.passed for sr in s_map.values())
            and all(d.passed for tier_ds in d_map.values() for d in tier_ds)
        )

    if _all_passed(current_diffs, current_spark_runs):
        emit_event(
            run_id,
            "fixer",
            "success",
            f"No repairs needed for {graph.pipeline_id}; parity already achieved.",
            {"iterations_used": 0},
            runs_dir=runs_dir,
        )
        return FixerResult(
            migration=migration,
            diffs_by_tier=current_diffs,
            spark_runs_by_tier=current_spark_runs,
            iterations_used=0,
            passed=True,
            history=history,
        )

    emit_event(
        run_id,
        "fixer",
        "start",
        f"Starting Fixer repair loop for {graph.pipeline_id} (max_iterations={max_iterations})",
        _collect_failure_evidence(current_diffs, current_spark_runs),
        runs_dir=runs_dir,
    )

    tiers_to_verify = list(current_spark_runs.keys())
    system = (
        "You are a senior PySpark compiler and data quality fixer. Given a failing PySpark "
        "migration, the failing pipeline step's T-SQL & business rule, and DuckDB-vs-PySpark "
        "diff examples or execution errors, return a minimal exact string patch "
        "(target_fragment -> replacement_fragment) on the PySpark code ONLY. "
        "Return strict JSON matching the schema."
    )

    iterations_used = 0
    for iteration in range(1, max_iterations + 1):
        iterations_used = iteration
        spark_err = next((sr.error for sr in current_spark_runs.values() if sr.error), None)
        failing_step = _locate_failing_step(graph, current_diffs, spark_err)
        evidence = _collect_failure_evidence(current_diffs, current_spark_runs)

        user = json.dumps(
            {
                "pipeline_id": graph.pipeline_id,
                "iteration": iteration,
                "failing_step": failing_step.model_dump(),
                "evidence": evidence,
                "pyspark_code": current_code,
            },
            sort_keys=True,
        )

        try:
            raw = complete(
                system,
                user,
                json_schema=FixProposal,
                mode=llm_mode,
                cache_dir=cache_dir,
            )
            proposal = FixProposal.model_validate_json(raw)
            cache_rec = get_cache_entry(system, user, json_schema=FixProposal, cache_dir=cache_dir) or {}
            patch_provenance = cache_rec.get("provenance") or {
                "source": "live-llm",
                "model": cache_rec.get("model", "unknown"),
                "recorded_date": cache_rec.get("created_at", ""),
            }
        except (CacheMissError, LLMError, ValueError) as exc:
            msg = f"Iteration {iteration}: LLM patch unavailable ({exc})"
            history.append(
                FixIterationRecord(
                    iteration=iteration,
                    failing_step_id=failing_step.id,
                    hypothesis="LLM call failed",
                    patch_applied=False,
                    passed=False,
                    summary=msg,
                )
            )
            emit_event(
                run_id,
                "fixer",
                "fail",
                msg,
                {"iteration": iteration, "error": str(exc)},
                runs_dir=runs_dir,
            )
            break

        patched_code = _apply_patch(current_code, proposal)
        if patched_code is None:
            msg = f"Iteration {iteration}: patch target_fragment not found or invalid Python syntax"
            history.append(
                FixIterationRecord(
                    iteration=iteration,
                    failing_step_id=failing_step.id,
                    hypothesis=proposal.hypothesis,
                    patch_applied=False,
                    passed=False,
                    summary=msg,
                )
            )
            emit_event(
                run_id,
                "fixer",
                "progress",
                msg,
                {
                    "iteration": iteration,
                    "hypothesis": proposal.hypothesis,
                    "patch_applied": False,
                },
                runs_dir=runs_dir,
            )
            continue

        current_code = patched_code

        # Re-run PySpark only (legacy DuckDB outputs are immutable!) and re-diff
        new_spark_runs: dict[str, EngineRunResult] = {}
        new_diffs: dict[str, list[DiffResult]] = {}
        for tier in tiers_to_verify:
            sr = run_pyspark_migration(current_code, parquet_paths_by_tier[tier])
            new_spark_runs[tier] = sr
            leg_run = legacy_runs_by_tier[tier]
            tier_diffs: list[DiffResult] = []
            for tgt in migration.legacy_sql_by_target:
                leg_rows = leg_run.rows_by_target.get(tgt, [])
                spk_rows = sr.rows_by_target.get(tgt, []) if sr.passed else []
                diff = diff_records(
                    tgt,
                    leg_rows,
                    spk_rows,
                    key_columns=key_columns_by_target.get(tgt),
                    tolerance=tolerance,
                )
                if not sr.passed:
                    diff.passed = False
                tier_diffs.append(diff)
            new_diffs[tier] = tier_diffs

        current_spark_runs = new_spark_runs
        current_diffs = new_diffs
        passed_now = _all_passed(current_diffs, current_spark_runs)
        summary = (
            f"Iteration {iteration}: {'PASS' if passed_now else 'FAIL'} after patching step {failing_step.id}"
        )
        history.append(
            FixIterationRecord(
                iteration=iteration,
                failing_step_id=failing_step.id,
                hypothesis=proposal.hypothesis,
                patch_applied=True,
                passed=passed_now,
                summary=summary,
            )
        )
        emit_event(
            run_id,
            "fixer",
            "progress",
            summary,
            {
                "iteration": iteration,
                "failing_step": failing_step.id,
                "hypothesis": proposal.hypothesis,
                "patch": {
                    "target_fragment": proposal.target_fragment,
                    "replacement_fragment": proposal.replacement_fragment,
                },
                "provenance": patch_provenance,
                "passed": passed_now,
            },
            runs_dir=runs_dir,
        )

        if passed_now:
            break

    final_passed = _all_passed(current_diffs, current_spark_runs)
    updated_migration = MigrationResult(
        pipeline_id=migration.pipeline_id,
        pyspark_code=current_code,
        legacy_sql_by_target=migration.legacy_sql_by_target,
        assumptions=migration.assumptions,
    )
    emit_event(
        run_id,
        "fixer",
        "success" if final_passed else "fail",
        f"Fixer finished in {iterations_used} iteration(s): {'PASS' if final_passed else 'FAIL'}",
        {"iterations_used": iterations_used, "passed": final_passed},
        runs_dir=runs_dir,
    )
    return FixerResult(
        migration=updated_migration,
        diffs_by_tier=current_diffs,
        spark_runs_by_tier=current_spark_runs,
        iterations_used=iterations_used,
        passed=final_passed,
        history=history,
    )
