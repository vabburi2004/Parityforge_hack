"""Tests for core.parser across all 3 legacy pipelines and LLM gap fallback."""

from __future__ import annotations

import json
from pathlib import Path

from core.llm import compute_prompt_hash
from core.parser import _GapResolution, parse_pipeline
from core.schema import LineageGraph


def test_parse_pipeline_a() -> None:
    graph, mermaid = parse_pipeline("pipelines/pipeline_a_fraud_enrichment")
    assert isinstance(graph, LineageGraph)
    assert graph.pipeline_id == "pipeline_a_fraud_enrichment"
    assert [s.name for s in graph.sources] == [
        "src_transactions",
        "src_customers",
        "src_merchants",
        "src_devices",
    ]
    step_types = {s.id: s.type for s in graph.steps}
    assert step_types == {
        "agg_device_posture": "aggregate",
        "filter_valid_txns": "filter",
        "join_customer_merchant_device": "join",
        "derive_fraud_features": "derive",
    }
    assert [t.name for t in graph.targets] == ["fact_enriched_transactions"]
    assert graph.targets[0].from_step == "derive_fraud_features"
    assert "flowchart LR" in mermaid
    assert "src_transactions --> filter_valid_txns" in mermaid
    assert "derive_fraud_features --> fact_enriched_transactions" in mermaid


def test_parse_pipeline_b_scd2() -> None:
    graph, mermaid = parse_pipeline("pipelines/pipeline_b_account_risk_scd2")
    assert graph.pipeline_id == "pipeline_b_account_risk_scd2"
    assert [s.name for s in graph.sources] == ["src_financial_txns"]
    assert [(s.id, s.type) for s in graph.steps] == [
        ("derive_risk_state", "derive"),
        ("filter_state_changes", "filter"),
        ("build_scd2_history", "scd2"),
    ]
    # Helper CTE lagged_states is inlined cleanly into filter_state_changes
    filter_step = next(s for s in graph.steps if s.id == "filter_state_changes")
    assert "LAG(" in filter_step.sql
    scd_step = next(s for s in graph.steps if s.id == "build_scd2_history")
    assert "LEAD(" in scd_step.sql
    assert "9999-12-31 23:59:59" in scd_step.sql
    assert graph.targets[0].name == "dim_account_risk_scd2"
    assert graph.targets[0].from_step == "build_scd2_history"
    assert "build_scd2_history --> dim_account_risk_scd2" in mermaid


def test_parse_pipeline_c_agg() -> None:
    graph, mermaid = parse_pipeline("pipelines/pipeline_c_merchant_tier_agg")
    assert graph.pipeline_id == "pipeline_c_merchant_tier_agg"
    assert [s.name for s in graph.sources] == ["src_bank_txns", "src_bank_customers"]
    assert [(s.id, s.type) for s in graph.steps] == [
        ("join_customer_master", "join"),
        ("derive_fee_components", "derive"),
        ("agg_category_monthly", "aggregate"),
    ]
    agg_step = next(s for s in graph.steps if s.id == "agg_category_monthly")
    assert "fraud_rate_truncated_int_pct" in agg_step.sql
    assert graph.targets[0].name == "agg_merchant_monthly_settlement"
    assert "agg_category_monthly --> agg_merchant_monthly_settlement" in mermaid


def test_parser_llm_gap_fallback_via_replay_cache(tmp_path: Path) -> None:
    """When a .dtsx step has no SQL CTE and no deterministic fallback, parser uses core.llm."""
    pdir = tmp_path / "gap_pipe"
    pdir.mkdir()
    dtsx = """<?xml version="1.0" encoding="utf-8"?>
<DTS:Executable xmlns:DTS="www.microsoft.com/SqlServer/Dts" DTS:ObjectName="gap_pipe">
  <DTS:Executables>
    <DTS:Executable>
      <DTS:ObjectData>
        <pipeline version="1">
          <components>
            <component id="1" name="src_tbl" componentClassID="Microsoft.OLEDBSource">
              <properties><property name="OpenRowset">[dbo].[tbl]</property></properties>
              <outputs><output id="101" name="Out"><outputColumns><outputColumn name="id" dataType="i4"/></outputColumns></output></outputs>
            </component>
            <component id="2" name="custom_scd_step" componentClassID="Microsoft.SCD">
              <properties><property name="HistoricalAttributes">status</property></properties>
              <inputs><input id="202" name="In"/></inputs>
              <outputs><output id="102" name="Out"/></outputs>
            </component>
            <component id="3" name="dest_tbl" componentClassID="Microsoft.OLEDBDestination">
              <properties><property name="OpenRowset">[dbo].[dest_tbl]</property></properties>
              <inputs><input id="203" name="In"><inputColumns><inputColumn name="id"/></inputColumns></input></inputs>
            </component>
          </components>
          <paths>
            <path id="1" startId="101" endId="202"/>
            <path id="2" startId="102" endId="203"/>
          </paths>
        </pipeline>
      </DTS:ObjectData>
    </DTS:Executable>
  </DTS:Executables>
</DTS:Executable>"""
    (pdir / "package.dtsx").write_text(dtsx, encoding="utf-8")

    # Pre-populate Replay cache for the exact gap prompt
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir()
    system = (
        "You are a senior ETL compiler engineer. Convert the provided SSIS component metadata "
        "and schema (no raw data) into valid T-SQL and a concise one-sentence business_rule. "
        "Return strict JSON matching the schema."
    )
    user = json.dumps(
        {
            "pipeline_id": "gap_pipe",
            "step_id": "custom_scd_step",
            "step_type": "scd2",
            "inputs": ["src_tbl"],
            "properties": {"HistoricalAttributes": "status"},
            "output_columns": [],
            "schemas": {"src_tbl": {"table": "dbo.tbl", "columns": [{"name": "id", "type": "int"}]}},
        },
        sort_keys=True,
    )
    h = compute_prompt_hash(system, user, _GapResolution)
    (cache_dir / f"{h}.json").write_text(
        json.dumps(
            {
                "prompt_hash": h,
                "temperature": 0,
                "response": json.dumps(
                    {
                        "sql": "SELECT id, 1 AS is_current FROM src_tbl",
                        "business_rule": "Track SCD2 status changes via LLM gap resolution.",
                    }
                ),
            }
        ),
        encoding="utf-8",
    )

    graph, _ = parse_pipeline(pdir, llm_mode="replay", cache_dir=cache_dir)
    assert graph.steps[0].sql == "SELECT id, 1 AS is_current FROM src_tbl"
    assert "LLM gap resolution" in graph.steps[0].business_rule
