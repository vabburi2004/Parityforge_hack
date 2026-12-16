"""Tests for Pydantic data contracts and AgentEvent JSONL telemetry."""

from __future__ import annotations

from pathlib import Path

from app.events import emit_event, get_events_path, read_events
from core.builder import build_migration
from core.parser import parse_pipeline
from core.schema import (
    AgentEvent,
    ColumnMismatch,
    ColumnSchema,
    DiffResult,
    LineageGraph,
    MigrationResult,
    SourceNode,
    StepNode,
    TargetNode,
)


def test_pydantic_contracts_roundtrip() -> None:
    graph = LineageGraph(
        pipeline_id="demo_pipe",
        sources=[SourceNode(name="s1", table="dbo.t1", columns=[ColumnSchema(name="id", type="int")])],
        steps=[
            StepNode(
                id="step1",
                type="filter",
                inputs=["s1"],
                sql="SELECT * FROM s1 WHERE id > 0",
                business_rule="Keep positive ids",
            )
        ],
        targets=[TargetNode(name="out_t1", from_step="step1", columns=["id"])],
    )
    assert LineageGraph.model_validate_json(graph.model_dump_json()) == graph

    mig = MigrationResult(
        pipeline_id="demo_pipe",
        pyspark_code="def step_step1(s1): return s1",
        legacy_sql_by_target={"out_t1": "SELECT * FROM s1 WHERE id > 0"},
        assumptions=["None"],
    )
    assert MigrationResult.model_validate_json(mig.model_dump_json()) == mig

    diff = DiffResult(
        target="out_t1",
        row_count_legacy=10,
        row_count_new=9,
        missing_rows=1,
        extra_rows=0,
        column_mismatches=[ColumnMismatch(column="id", count=1, examples=[{"legacy": 5, "new": None}])],
        passed=False,
    )
    assert DiffResult.model_validate_json(diff.model_dump_json()) == diff

    ev = AgentEvent(agent="system", status="start", message="init", payload={"k": 1})
    assert AgentEvent.model_validate_json(ev.model_dump_json()).agent == "system"


def test_agent_events_written_to_runs_jsonl(tmp_path: Path) -> None:
    run_id = "test_run_001"
    emit_event(run_id, "system", "start", "Run initialized", {"env": "test"}, runs_dir=tmp_path)

    graph, _ = parse_pipeline(
        "pipelines/pipeline_b_account_risk_scd2",
        run_id=run_id,
        runs_dir=tmp_path,
    )
    build_migration(graph, run_id=run_id, runs_dir=tmp_path)

    events_file = get_events_path(run_id, runs_dir=tmp_path)
    assert events_file.exists()

    events = read_events(run_id, runs_dir=tmp_path)
    agents = [e.agent for e in events]
    statuses = [(e.agent, e.status) for e in events]

    assert "system" in agents
    assert ("parser", "start") in statuses
    assert ("parser", "success") in statuses
    assert ("builder", "start") in statuses
    assert ("builder", "success") in statuses
