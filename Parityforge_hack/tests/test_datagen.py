"""Tests for verify.datagen 3-tier Parquet generation and LLM proposal validation."""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow.parquet as pq

from core.llm import compute_prompt_hash
from core.parser import parse_pipeline
from verify.datagen import (
    EdgeCaseSpec,
    _EdgeCaseProposalList,
    _validate_edge_proposal,
    generate_test_data,
)


def test_validate_edge_proposal_filters_unknown_tables_and_columns() -> None:
    graph, _ = parse_pipeline("pipelines/pipeline_b_account_risk_scd2")
    bad = EdgeCaseSpec(
        case_id="BAD",
        category="x",
        target_step="derive_risk_state",
        targeted_rule="r",
        source_table="nonexistent_table",
        mutations={"col": 1},
    )
    assert _validate_edge_proposal(bad, graph) is None

    good = EdgeCaseSpec(
        case_id="GOOD",
        category="threshold",
        target_step="derive_risk_state",
        targeted_rule="risk >= 50",
        source_table="src_financial_txns",
        mutations={"Sender_Account_Risk_Score": "50.0", "bogus_col": 123},
    )
    validated = _validate_edge_proposal(good, graph)
    assert validated is not None
    assert validated.mutations == {"Sender_Account_Risk_Score": 50.0}


def test_generate_test_data_three_tiers_and_manifest(tmp_path: Path) -> None:
    graph, _ = parse_pipeline("pipelines/pipeline_c_merchant_tier_agg")
    manifest = generate_test_data(
        graph,
        "test_dg_c",
        runs_dir=tmp_path,
        seed=42,
        scale_rows=500,
        llm_mode="replay",
        cache_dir="cache",
    )

    assert set(manifest["tiers"].keys()) == {"baseline", "edge_cases", "scale"}
    assert manifest["tiers"]["scale"]["src_bank_txns"]["row_count"] == 500
    assert len(manifest["edge_cases"]) >= 4

    manifest_file = tmp_path / "test_dg_c" / "data" / "manifest.json"
    assert manifest_file.exists()

    # Verify Parquet readable and contains synthetic edge-case markers
    edge_pq = Path(manifest["tiers"]["edge_cases"]["src_bank_txns"]["parquet_path"])
    rows = pq.read_table(edge_pq).to_pylist()
    assert any(r["transaction_id"] == 9000001 for r in rows)
    assert any(r["customer_id"] == 0 for r in rows)
