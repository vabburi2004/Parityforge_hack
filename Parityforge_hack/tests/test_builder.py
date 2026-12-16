"""Tests for core.builder PySpark AST generation and DuckDB SQL baseline."""

from __future__ import annotations

import ast

import pytest
import sqlglot

from core.builder import build_migration
from core.parser import parse_pipeline


@pytest.mark.parametrize(
    "pipeline_dir,expected_step_fns,expected_target",
    [
        (
            "pipelines/pipeline_a_fraud_enrichment",
            [
                "step_agg_device_posture",
                "step_filter_valid_txns",
                "step_join_customer_merchant_device",
                "step_derive_fraud_features",
            ],
            "fact_enriched_transactions",
        ),
        (
            "pipelines/pipeline_b_account_risk_scd2",
            [
                "step_derive_risk_state",
                "step_filter_state_changes",
                "step_build_scd2_history",
            ],
            "dim_account_risk_scd2",
        ),
        (
            "pipelines/pipeline_c_merchant_tier_agg",
            [
                "step_join_customer_master",
                "step_derive_fee_components",
                "step_agg_category_monthly",
            ],
            "agg_merchant_monthly_settlement",
        ),
    ],
)
def test_builder_ast_and_duckdb_sql_for_all_pipelines(
    pipeline_dir: str,
    expected_step_fns: list[str],
    expected_target: str,
) -> None:
    graph, _ = parse_pipeline(pipeline_dir)
    result = build_migration(graph)

    # 1. Valid Python syntax
    tree = ast.parse(result.pyspark_code)
    fn_defs = {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)}

    # 2. Expected functions + signatures match LineageGraph
    assert "create_spark_session" in fn_defs
    assert "run_pipeline" in fn_defs
    for step, expected_fn in zip(graph.steps, expected_step_fns):
        assert expected_fn in fn_defs
        arg_names = [a.arg for a in fn_defs[expected_fn].args.args]
        assert arg_names == step.inputs

    # 3. Valid DuckDB SQL for every target
    assert expected_target in result.legacy_sql_by_target
    duckdb_sql = result.legacy_sql_by_target[expected_target]
    parsed_duck = sqlglot.parse(duckdb_sql, read="duckdb")
    assert len(parsed_duck) == 1


def test_builder_preserves_tricky_semantics() -> None:
    # Pipeline A: ISNULL -> COALESCE & DATEDIFF argument order swap for Spark
    g_a, _ = parse_pipeline("pipelines/pipeline_a_fraud_enrichment")
    res_a = build_migration(g_a)
    assert "COALESCE(loan_status, 'No_Loan')" in res_a.pyspark_code
    assert "DATEDIFF(CAST(CAST(transaction_ts AS DATE) AS TIMESTAMP), CAST(CAST(customer_since AS DATE) AS TIMESTAMP))" in res_a.pyspark_code
    assert "DATE_DIFF('DAY'" in res_a.legacy_sql_by_target["fact_enriched_transactions"]

    # Pipeline B: SCD2 TIMESTAMPADD + sentinel 9999-12-31 23:59:59
    g_b, _ = parse_pipeline("pipelines/pipeline_b_account_risk_scd2")
    res_b = build_migration(g_b)
    assert "TIMESTAMPADD(SECOND, -1" in res_b.pyspark_code
    assert "9999-12-31 23:59:59" in res_b.pyspark_code
    assert "INTERVAL (-1) SECOND" in res_b.legacy_sql_by_target["dim_account_risk_scd2"]

    # Pipeline C: Integer-division trap preserved via DIV (Spark) and // (DuckDB)
    g_c, _ = parse_pipeline("pipelines/pipeline_c_merchant_tier_agg")
    res_c = build_migration(g_c)
    assert " DIV NULLIF(COUNT(*), 0)" in res_c.pyspark_code
    assert " // NULLIF(COUNT(*), 0)" in res_c.legacy_sql_by_target["agg_merchant_monthly_settlement"]
    assert any("integer division" in a.lower() for a in res_c.assumptions)
