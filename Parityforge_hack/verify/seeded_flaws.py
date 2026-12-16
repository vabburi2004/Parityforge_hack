"""Seeded-flaw generators and replay cache seeding for ParityForge demos and tests."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from core.builder import build_migration
from core.llm import _write_cache, compute_prompt_hash
from core.parser import parse_pipeline
from core.schema import LineageGraph, MigrationResult
from verify.datagen import (
    DATASET_FILE_MAP,
    EdgeCaseSpec,
    _EdgeCaseProposalList,
    _load_csv_rows,
    _profile_rows,
    generate_test_data,
)
from verify.differ import diff_records
from verify.fixer import FixProposal, _collect_failure_evidence, _locate_failing_step
from verify.runner import run_duckdb_baseline, run_pyspark_migration


def inject_seeded_flaw(pipeline_id: str, migration: MigrationResult) -> tuple[MigrationResult, str]:
    """Return a deliberately flawed MigrationResult + flaw description without altering legacy SQL."""
    code = migration.pyspark_code
    if pipeline_id == "pipeline_a_fraud_enrichment":
        target = "df = df.join(agg_device_posture.alias('d'), on=F.expr('t.customer_id = d.customer_id'), how='left')"
        flawed = "df = df.join(agg_device_posture.alias('d'), on=F.expr('t.customer_id = d.customer_id'), how='inner')"
        desc = "LEFT vs INNER join on agg_device_posture (drops customers with 0 devices)"
    elif pipeline_id == "pipeline_b_account_risk_scd2":
        target = "COALESCE(TIMESTAMPADD(SECOND, -1, LEAD(event_ts) OVER (PARTITION BY account_id ORDER BY event_ts ASC, last_txn_id ASC)), CAST('9999-12-31 23:59:59' AS TIMESTAMP))"
        flawed = "COALESCE(LEAD(event_ts) OVER (PARTITION BY account_id ORDER BY event_ts ASC, last_txn_id ASC), CAST('9999-12-31 23:59:59' AS TIMESTAMP))"
        desc = "SCD2 effective_to off-by-one second (missing TIMESTAMPADD(SECOND, -1, ...))"
    elif pipeline_id == "pipeline_c_merchant_tier_agg":
        target = " DIV NULLIF(COUNT(*), 0)"
        flawed = " / NULLIF(COUNT(*), 0)"
        desc = "T-SQL integer-division trap replaced with floating-point division '/'"
    else:
        raise ValueError(f"Unsupported pipeline_id for seeded flaw: {pipeline_id}")

    if target not in code:
        raise ValueError(f"Expected fragment not found in generated PySpark code for {pipeline_id}")

    return (
        MigrationResult(
            pipeline_id=migration.pipeline_id,
            pyspark_code=code.replace(target, flawed, 1),
            legacy_sql_by_target=dict(migration.legacy_sql_by_target),
            assumptions=list(migration.assumptions),
        ),
        desc,
    )


def _record_datagen_cache_entry(
    graph: LineageGraph,
    profiles: dict[str, dict[str, Any]],
    proposals: list[EdgeCaseSpec],
    cache_dir: Path,
) -> None:
    system = (
        "You are a senior data quality engineer. Given ONLY table schemas, aggregate statistics, "
        "and transformation business rules (never raw data), propose edge-case test rows covering "
        "NULL join keys, boundary thresholds, zero denominators, rounding, and SCD2 transitions. "
        "Return strict JSON matching the schema."
    )
    user = json.dumps(
        {
            "pipeline_id": graph.pipeline_id,
            "sources": {
                s.name: {
                    "table": s.table,
                    "columns": [c.model_dump() for c in s.columns],
                    "stats": profiles.get(s.name, {}),
                }
                for s in graph.sources
            },
            "steps": [
                {"id": st.id, "type": st.type, "business_rule": st.business_rule}
                for st in graph.steps
            ],
        },
        sort_keys=True,
    )
    schema_dict = _EdgeCaseProposalList.model_json_schema()
    h = compute_prompt_hash(system, user, schema_dict)
    _write_cache(
        cache_path=cache_dir / f"{h}.json",
        prompt_hash=h,
        mode="recorded_replay",
        model="parityforge-deterministic-seed",
        system=system,
        user=user,
        schema_dict=schema_dict,
        response_text=_EdgeCaseProposalList(proposals=proposals).model_dump_json(),
        source_type="authored-fixture",
    )


def record_seeded_flaw_cache(cache_dir: str | Path = "cache", runs_dir: str | Path = "runs") -> list[str]:
    """Generate and cache datagen edge-case proposals and Fixer patches for all 3 seeded flaws."""
    cdir = Path(cache_dir)
    cdir.mkdir(parents=True, exist_ok=True)
    recorded_hashes: list[str] = []

    configs = [
        (
            "pipeline_a_fraud_enrichment",
            "pipelines/pipeline_a_fraud_enrichment",
            {"fact_enriched_transactions": ["transaction_id"]},
            [
                EdgeCaseSpec(
                    case_id="LLM_A_CASE_INSENSITIVE_COUNTRY",
                    category="string_case_boundary",
                    target_step="derive_fraud_features",
                    targeted_rule="UPPER(IP_country) <> UPPER(customer_country) cross-border check",
                    source_table="src_transactions",
                    mutations={"IP_country": "usa", "international": "No"},
                )
            ],
            FixProposal(
                hypothesis="Inner join on agg_device_posture drops customers with zero registered devices; must be LEFT OUTER JOIN.",
                target_fragment="df = df.join(agg_device_posture.alias('d'), on=F.expr('t.customer_id = d.customer_id'), how='inner')",
                replacement_fragment="df = df.join(agg_device_posture.alias('d'), on=F.expr('t.customer_id = d.customer_id'), how='left')",
                explanation="Restore LEFT join so unmatched customers receive NULL device posture and coalesce to 0.",
            ),
        ),
        (
            "pipeline_b_account_risk_scd2",
            "pipelines/pipeline_b_account_risk_scd2",
            {"dim_account_risk_scd2": ["account_id", "version_seq"]},
            [
                EdgeCaseSpec(
                    case_id="LLM_B_EXACT_BALANCE_THRESHOLD",
                    category="boundary_threshold",
                    target_step="derive_risk_state",
                    targeted_rule="Balance_After >= 100000.0 assigns WHALE tier",
                    source_table="src_financial_txns",
                    mutations={"Balance_After": 100000.0, "Sender_Account_Risk_Score": 25.0},
                )
            ],
            FixProposal(
                hypothesis="effective_to equals next effective_from directly instead of subtracting 1 second (DATEADD(SECOND, -1, ...)).",
                target_fragment="COALESCE(LEAD(event_ts) OVER (PARTITION BY account_id ORDER BY event_ts ASC, last_txn_id ASC), CAST('9999-12-31 23:59:59' AS TIMESTAMP))",
                replacement_fragment="COALESCE(TIMESTAMPADD(SECOND, -1, LEAD(event_ts) OVER (PARTITION BY account_id ORDER BY event_ts ASC, last_txn_id ASC)), CAST('9999-12-31 23:59:59' AS TIMESTAMP))",
                explanation="Subtract 1 second from next event timestamp via TIMESTAMPADD(SECOND, -1, ...) for non-overlapping closed SCD2 intervals.",
            ),
        ),
        (
            "pipeline_c_merchant_tier_agg",
            "pipelines/pipeline_c_merchant_tier_agg",
            {"agg_merchant_monthly_settlement": ["year", "month", "merchant_category", "customer_match_status"]},
            [
                EdgeCaseSpec(
                    case_id="LLM_C_ELECTRONICS_THRESHOLD",
                    category="boundary_threshold",
                    target_step="derive_fee_components",
                    targeted_rule="electronics with amount >= 500.0 uses 0.0225 interchange rate",
                    source_table="src_bank_txns",
                    mutations={"merchant_category": "electronics", "amount": 500.0, "is_fraud": 1},
                )
            ],
            FixProposal(
                hypothesis="Floating-point '/' produces decimal fraud_rate_truncated_int_pct instead of T-SQL integer division truncation.",
                target_fragment=" / NULLIF(COUNT(*), 0)",
                replacement_fragment=" DIV NULLIF(COUNT(*), 0)",
                explanation="Use Spark SQL integer division operator DIV to preserve T-SQL BIGINT/BIGINT truncation.",
            ),
        ),
    ]

    fixer_system = (
        "You are a senior PySpark compiler and data quality fixer. Given a failing PySpark "
        "migration, the failing pipeline step's T-SQL & business rule, and DuckDB-vs-PySpark "
        "diff examples or execution errors, return a minimal exact string patch "
        "(target_fragment -> replacement_fragment) on the PySpark code ONLY. "
        "Return strict JSON matching the schema."
    )

    for pid, pdir, keys_map, dg_proposals, fix_proposal in configs:
        graph, _ = parse_pipeline(pdir)

        # 1. Record datagen schema+stats proposal prompt into cache/
        baseline_data = {}
        profiles = {}
        for src in graph.sources:
            csv_path = DATASET_FILE_MAP[src.table]
            if pid == "pipeline_c_merchant_tier_agg" and src.name == "src_bank_txns":
                rows = _load_csv_rows(
                    csv_path,
                    src,
                    limit=10_000,
                    seed=42,
                    sample_mode="reservoir",
                    required_predicate=lambda r: r.get("customer_id") == 0,
                )
            else:
                rows = _load_csv_rows(csv_path, src)
            baseline_data[src.name] = rows
            profiles[src.name] = _profile_rows(rows, src)
        _record_datagen_cache_entry(graph, profiles, dg_proposals, cdir)

        # 2. Generate test data (now hits datagen cache) and run flawed migration to record exact Fixer prompt
        mig = build_migration(graph)
        flawed_mig, _ = inject_seeded_flaw(pid, mig)
        rid = f"cache_seed_{pid}"
        manifest = generate_test_data(
            graph, rid, runs_dir=runs_dir, seed=42, scale_rows=1000, llm_mode="replay", cache_dir=cdir
        )
        pq_by_tier = {
            tier: {sn: Path(info["parquet_path"]) for sn, info in srcs.items()}
            for tier, srcs in manifest["tiers"].items()
        }

        diffs_by_tier = {}
        spark_runs = {}
        for tier in ("edge_cases", "baseline"):
            leg = run_duckdb_baseline(flawed_mig.legacy_sql_by_target, graph.sources, pq_by_tier[tier])
            spk = run_pyspark_migration(flawed_mig.pyspark_code, pq_by_tier[tier])
            spark_runs[tier] = spk
            tier_diffs = []
            for tgt in flawed_mig.legacy_sql_by_target:
                d = diff_records(
                    tgt,
                    leg.rows_by_target.get(tgt, []),
                    spk.rows_by_target.get(tgt, []),
                    key_columns=keys_map[tgt],
                )
                if not leg.passed or not spk.passed:
                    d.passed = False
                tier_diffs.append(d)
            diffs_by_tier[tier] = tier_diffs

        failing_step = _locate_failing_step(graph, diffs_by_tier, None)
        evidence = _collect_failure_evidence(diffs_by_tier, spark_runs)
        fixer_user = json.dumps(
            {
                "pipeline_id": graph.pipeline_id,
                "iteration": 1,
                "failing_step": failing_step.model_dump(),
                "evidence": evidence,
                "pyspark_code": flawed_mig.pyspark_code,
            },
            sort_keys=True,
        )
        schema_dict = FixProposal.model_json_schema()
        h = compute_prompt_hash(fixer_system, fixer_user, schema_dict)
        _write_cache(
            cache_path=cdir / f"{h}.json",
            prompt_hash=h,
            mode="recorded_replay",
            model="parityforge-deterministic-seed",
            system=fixer_system,
            user=fixer_user,
            schema_dict=schema_dict,
            response_text=fix_proposal.model_dump_json(),
            source_type="authored-fixture",
        )
        recorded_hashes.append(h)

    return recorded_hashes
