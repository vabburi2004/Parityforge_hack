"""Immutable Pydantic v2 data contracts for ParityForge."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Literal

from pydantic import BaseModel, Field


class ColumnSchema(BaseModel):
    """Schema descriptor for a source column."""

    name: str
    type: str


class SourceNode(BaseModel):
    """Source table definition extracted from SSIS / SQL."""

    name: str
    table: str
    columns: list[ColumnSchema] = Field(default_factory=list)


StepType = Literal["join", "filter", "aggregate", "derive", "scd2", "union"]


class StepNode(BaseModel):
    """Single transformation step in the logical lineage DAG."""

    id: str
    type: StepType
    inputs: list[str] = Field(default_factory=list)
    sql: str
    business_rule: str


class TargetNode(BaseModel):
    """Destination table produced by a terminal step."""

    name: str
    from_step: str
    columns: list[str] = Field(default_factory=list)


class LineageGraph(BaseModel):
    """Normalized pipeline DAG connecting sources, transformation steps, and targets."""

    pipeline_id: str
    sources: list[SourceNode]
    steps: list[StepNode]
    targets: list[TargetNode]


class MigrationResult(BaseModel):
    """Compiled PySpark migration code and DuckDB baseline SQL."""

    pipeline_id: str
    pyspark_code: str
    legacy_sql_by_target: dict[str, str]
    assumptions: list[str] = Field(default_factory=list)


class ColumnMismatch(BaseModel):
    """Summary of value discrepancies observed for a single output column."""

    column: str
    count: int
    examples: list[dict[str, Any]] = Field(default_factory=list)


class DiffResult(BaseModel):
    """Verification parity outcome for a single target table."""

    target: str
    row_count_legacy: int
    row_count_new: int
    missing_rows: int
    extra_rows: int
    column_mismatches: list[ColumnMismatch] = Field(default_factory=list)
    passed: bool


AgentName = Literal["parser", "builder", "tester", "fixer", "system"]
EventStatus = Literal["start", "progress", "success", "fail"]


class AgentEvent(BaseModel):
    """Structured telemetry event written as JSONL to runs/<run_id>/events.jsonl."""

    ts: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    agent: AgentName
    status: EventStatus
    message: str
    payload: dict[str, Any] = Field(default_factory=dict)
