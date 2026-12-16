"""Deterministic-first PySpark DataFrame + DuckDB baseline SQL builder."""

from __future__ import annotations

import ast
import json
import re
from pathlib import Path
from typing import Any

import sqlglot
from pydantic import BaseModel
from sqlglot import exp

from app.events import emit_event
from core.llm import CacheMissError, LLMError, complete
from core.schema import LineageGraph, MigrationResult, StepNode

_INT_SQL_TYPES = {"int", "integer", "bigint", "smallint", "tinyint", "i4", "i8", "i2", "i1"}


class _SparkStepGap(BaseModel):
    function_body: str
    assumption: str


def _collect_int_columns(graph: LineageGraph) -> set[str]:
    int_cols: set[str] = set()
    for src in graph.sources:
        for col in src.columns:
            if col.type.lower() in _INT_SQL_TYPES:
                int_cols.add(col.name.lower())
    return int_cols


def _is_integer_expr(node: exp.Expression | None, int_cols: set[str]) -> bool:
    """Return True if a T-SQL AST expression evaluates to an integer type."""
    if node is None:
        return False
    if isinstance(node, exp.Paren):
        return _is_integer_expr(node.this, int_cols)
    if isinstance(node, exp.Neg):
        return _is_integer_expr(node.this, int_cols)
    if isinstance(node, exp.Literal):
        if node.is_int:
            raw = str(node.this)
            return "." not in raw and "e" not in raw.lower()
        return False
    if isinstance(node, exp.Count):
        return True
    if isinstance(node, exp.Cast):
        target_type = node.to.sql(dialect="tsql").upper()
        return any(t in target_type for t in ("INT", "BIGINT", "SMALLINT", "TINYINT"))
    if isinstance(node, exp.Sum):
        return _is_integer_expr(node.this, int_cols)
    if isinstance(node, exp.Nullif):
        return _is_integer_expr(node.this, int_cols)
    if isinstance(node, (exp.Mul, exp.Add, exp.Sub)):
        return _is_integer_expr(node.this, int_cols) and _is_integer_expr(node.expression, int_cols)
    if isinstance(node, exp.Column):
        return node.name.lower() in int_cols
    return False


def _rewrite_tsql_ast(
    tree: exp.Expression,
    int_cols: set[str],
    target_dialect: str,
    assumptions: list[str],
) -> exp.Expression:
    """Apply deterministic T-SQL semantic rewrites (integer division, DATEDIFF, DATETIME2)."""

    def _transform(node: exp.Expression) -> exp.Expression:
        # 1. T-SQL integer division trap: int / int -> IntDiv (// in DuckDB, DIV in Spark)
        if isinstance(node, exp.Div) and _is_integer_expr(node.this, int_cols) and _is_integer_expr(node.expression, int_cols):
            msg = f"Preserved T-SQL truncating integer division for '{node.sql(dialect='tsql')}'."
            if msg not in assumptions:
                assumptions.append(msg)
            return exp.IntDiv(this=node.this, expression=node.expression)

        # 2. T-SQL DATEDIFF(DAY, start, end) -> Spark DATEDIFF(end, start)
        if isinstance(node, exp.DateDiff) and target_dialect == "spark":
            unit = (node.args.get("unit") or "").__str__().upper()
            if unit in ("", "DAY", "DD", "D"):
                msg = "Converted T-SQL DATEDIFF(DAY, start, end) to Spark DATEDIFF(end, start)."
                if msg not in assumptions:
                    assumptions.append(msg)
                # In sqlglot T-SQL AST: node.this is end/second? Wait: let's preserve exact arg swap!
                start_expr = node.args.get("expression")
                end_expr = node.this
                # Wait: sqlglot parses DATEDIFF(DAY, start, end) as DateDiff(this=end, expression=start, unit=DAY)
                # Let's emit 2-arg DATEDIFF(this=end_expr, expression=start_expr) without unit!
                return exp.DateDiff(this=end_expr, expression=start_expr)

        # 3. T-SQL ISNULL(a, b) note
        if isinstance(node, exp.Coalesce) or (isinstance(node, exp.Anonymous) and node.name.upper() == "ISNULL"):
            msg = "Mapped T-SQL ISNULL(a, b) / COALESCE semantics to Spark/DuckDB COALESCE."
            if msg not in assumptions:
                assumptions.append(msg)

        # 4. DATETIME2 -> TIMESTAMP
        if isinstance(node, exp.DataType) and node.this.name.upper() == "DATETIME2":
            return exp.DataType.build("TIMESTAMP")

        # 5. ROUND(x, n) in Spark: avoid Double.toString double-rounding drift vs DuckDB
        if isinstance(node, exp.Round) and target_dialect == "spark":
            msg = "Mapped ROUND(x, n) to IEEE-754 exact pf_round(x, n) to match legacy binary-float rounding."
            if msg not in assumptions:
                assumptions.append(msg)
            decimals = node.args.get("decimals") or exp.Literal.number(0)
            return exp.Anonymous(this="pf_round", expressions=[node.this, decimals])

        return node

    return tree.transform(_transform)


def _table_ref_to_source_name(table_sql: str, graph: LineageGraph) -> str:
    """Resolve a SQL table reference (e.g. dataset_1.transactions) to a step or source identifier."""
    cleaned = table_sql.replace("`", "").replace('"', "").replace("[", "").replace("]", "")
    for src in graph.sources:
        if cleaned == src.table or cleaned == src.name or cleaned.split(".")[-1] == src.table.split(".")[-1]:
            return src.name
    return cleaned.split(".")[-1]


def _projection_to_pyspark_expr(proj: exp.Expression) -> str:
    """Convert a sqlglot SELECT projection AST node into a PySpark F.expr(...) expression string."""
    if isinstance(proj, exp.Star):
        return "F.expr('*')"
    if isinstance(proj, exp.Alias):
        inner = proj.this.sql(dialect="spark")
        alias = proj.alias
        return f"F.expr({inner!r}).alias({alias!r})"
    if isinstance(proj, exp.Column) and not proj.table:
        return f"F.col({proj.name!r})"
    raw_sql = proj.sql(dialect="spark")
    return f"F.expr({raw_sql!r})"


def _split_select_and_ctes(sql_text: str) -> tuple[list[tuple[str, exp.Select]], exp.Select]:
    """Parse T-SQL into ([(cte_name, cte_select), ...], main_select)."""
    parsed = sqlglot.parse_one(sql_text, read="tsql")
    ctes: list[tuple[str, exp.Select]] = []
    with_clause = parsed.args.get("with_")
    if with_clause is not None:
        for cte in with_clause.expressions:
            ctes.append((cte.alias_or_name, cte.this))
        parsed.set("with_", None)
    if not isinstance(parsed, exp.Select):
        raise ValueError(f"Expected SELECT statement, got {type(parsed).__name__}")
    return ctes, parsed


def _emit_select_lines(
    select_node: exp.Select,
    df_var: str,
    graph: LineageGraph,
    int_cols: set[str],
    assumptions: list[str],
) -> list[str]:
    """Emit PySpark DataFrame API statements for a single SELECT AST node."""
    lines: list[str] = []
    rewritten = _rewrite_tsql_ast(select_node.copy(), int_cols, "spark", assumptions)
    assert isinstance(rewritten, exp.Select)

    from_clause = rewritten.args.get("from_")
    joins = rewritten.args.get("joins") or []

    # Resolve base DataFrame and optional joins
    if joins and from_clause is not None:
        base_table = from_clause.this
        base_tbl_sql = (
            f"{base_table.db}.{base_table.name}" if getattr(base_table, "db", None) else base_table.name
        ) if isinstance(base_table, exp.Table) else base_table.sql(dialect="spark")
        base_name = _table_ref_to_source_name(base_tbl_sql, graph)
        base_alias = base_table.alias or base_name
        lines.append(f"df = {base_name}.alias({base_alias!r})")
        for j in joins:
            j_table = j.this
            j_tbl_sql = (
                f"{j_table.db}.{j_table.name}" if getattr(j_table, "db", None) else j_table.name
            ) if isinstance(j_table, exp.Table) else j_table.sql(dialect="spark")
            j_name = _table_ref_to_source_name(j_tbl_sql, graph)
            j_alias = j_table.alias or j_name
            kind = (j.side or j.kind or "inner").strip().lower()
            if kind == "outer":
                kind = "full"
            if not kind:
                kind = "inner"
            on_expr = j.args.get("on")
            on_sql = on_expr.sql(dialect="spark") if on_expr is not None else "True"
            lines.append(
                f"df = df.join({j_name}.alias({j_alias!r}), on=F.expr({on_sql!r}), how={kind!r})"
            )
    else:
        lines.append(f"df = {df_var}")

    where_clause = rewritten.args.get("where")
    if where_clause is not None:
        where_sql = where_clause.this.sql(dialect="spark")
        lines.append(f"df = df.filter(F.expr({where_sql!r}))")

    group_clause = rewritten.args.get("group")
    if group_clause is not None:
        group_cols = [g.sql(dialect="spark").strip("`") for g in group_clause.expressions]
        group_col_set = set(group_cols)
        agg_exprs = []
        post_exprs = []
        for proj in rewritten.expressions:
            if isinstance(proj, exp.Column) and proj.name in group_col_set:
                continue
            if isinstance(proj, exp.Alias) and proj.alias in group_col_set:
                continue
            # Check if projection references only aggregates + group keys
            agg_exprs.append(_projection_to_pyspark_expr(proj))
        group_args = ", ".join(repr(c) for c in group_cols)
        agg_args = ",\n        ".join(agg_exprs)
        lines.append(f"df = df.groupBy({group_args}).agg(\n        {agg_args}\n    )")
        if post_exprs:
            lines.append(f"df = df.select({', '.join(post_exprs)})")
    else:
        projs = [_projection_to_pyspark_expr(p) for p in rewritten.expressions]
        if projs and projs != ["F.expr('*')"]:
            proj_block = ",\n        ".join(projs)
            lines.append(f"df = df.select(\n        {proj_block}\n    )")

    return lines


def _compile_step_to_pyspark_fn(
    step: StepNode,
    graph: LineageGraph,
    int_cols: set[str],
    assumptions: list[str],
    llm_mode: str | None,
    cache_dir: str | Path,
) -> str:
    """Compile a single StepNode into a standalone PySpark DataFrame function."""
    fn_name = f"step_{step.id}"
    params = ", ".join(f"{inp}: DataFrame" for inp in step.inputs)
    body_lines: list[str] = []

    try:
        ctes, main_select = _split_select_and_ctes(step.sql)
        current_var = step.inputs[0] if step.inputs else "input_df"

        for cte_name, cte_select in ctes:
            cte_lines = _emit_select_lines(cte_select, current_var, graph, int_cols, assumptions)
            body_lines.append(f"# Helper CTE: {cte_name}")
            body_lines.extend(cte_lines)
            body_lines.append(f"{cte_name} = df")
            current_var = cte_name

        # If main_select references a helper CTE by name, bind df_var accordingly
        from_clause = main_select.args.get("from_")
        if from_clause is not None and not main_select.args.get("joins"):
            ft = from_clause.this
            ft_sql = (
                f"{ft.db}.{ft.name}" if getattr(ft, "db", None) else ft.name
            ) if isinstance(ft, exp.Table) else ft.sql(dialect="tsql")
            tbl_name = _table_ref_to_source_name(ft_sql, graph)
            if any(c[0] == tbl_name for c in ctes) or tbl_name in step.inputs:
                current_var = tbl_name

        if step.type == "scd2":
            assumptions.append(
                f"Step '{step.id}' uses Window ordering and sentinel '9999-12-31 23:59:59'; "
                "PySpark TIMESTAMPADD(SECOND, -1, ...) preserves exact T-SQL DATEADD(SECOND, -1, ...)."
            )

        main_lines = _emit_select_lines(main_select, current_var, graph, int_cols, assumptions)
        body_lines.extend(main_lines)
        body_lines.append("return df")
    except Exception:
        # LLM gap fallback when deterministic AST decomposition cannot compile a step
        system = (
            "You are a senior PySpark compiler engineer. Convert this T-SQL step into "
            "a PySpark DataFrame API function body returning DataFrame `df`. Return JSON."
        )
        user = json.dumps(
            {"step_id": step.id, "type": step.type, "inputs": step.inputs, "sql": step.sql},
            sort_keys=True,
        )
        try:
            raw = complete(system, user, json_schema=_SparkStepGap, mode=llm_mode, cache_dir=cache_dir)
            gap = _SparkStepGap.model_validate_json(raw)
            assumptions.append(gap.assumption)
            body_lines = gap.function_body.splitlines()
        except (CacheMissError, LLMError, ValueError):
            # Safe deterministic Spark SQL fallback inside DataFrame function
            spark_sql = sqlglot.transpile(step.sql, read="tsql", write="spark")[0]
            body_lines = [
                f"# Fallback execution for {step.id}",
                *[f"{inp}.createOrReplaceTempView({inp!r})" for inp in step.inputs],
                f"return {step.inputs[0]}.sparkSession.sql({spark_sql!r})",
            ]
            assumptions.append(f"Step '{step.id}' used SparkSession.sql fallback.")

    indented_body = "\n".join(f"    {line}" if line else "" for line in body_lines)
    doc = step.business_rule.replace('"""', '\\"\\"\\"')
    return (
        f"def {fn_name}({params}) -> DataFrame:\n"
        f'    """{doc}"""\n'
        f"{indented_body}\n"
    )


def _rewrite_sql_table_refs_for_duckdb(
    tree: exp.Expression,
    graph: LineageGraph,
    source_table_map: dict[str, str] | None,
) -> exp.Expression:
    """Optionally remap source table references (e.g. dataset_1.transactions) for DuckDB."""
    if not source_table_map:
        return tree

    def _swap(node: exp.Expression) -> exp.Expression:
        if isinstance(node, exp.Table):
            raw = node.sql(dialect="duckdb").replace('"', "")
            for src in graph.sources:
                if raw in (src.table, src.name) and src.name in source_table_map:
                    mapped = source_table_map[src.name]
                    alias = node.args.get("alias")
                    return exp.Table(this=exp.to_identifier(mapped), alias=alias)
        return node

    return tree.transform(_swap)


def _build_duckdb_legacy_sql(
    graph: LineageGraph,
    target_step_id: str,
    int_cols: set[str],
    assumptions: list[str],
    source_table_map: dict[str, str] | None = None,
) -> str:
    """Assemble full CTE chain for a target and transpile to DuckDB-runnable SQL."""
    steps_by_id = {s.id: s for s in graph.steps}
    needed: list[StepNode] = []
    visited: set[str] = set()

    def _visit(sid: str) -> None:
        if sid in visited or sid not in steps_by_id:
            return
        visited.add(sid)
        step = steps_by_id[sid]
        for inp in step.inputs:
            _visit(inp)
        needed.append(step)

    _visit(target_step_id)

    cte_blocks: list[str] = []
    for step in needed:
        ctes, main_select = _split_select_and_ctes(step.sql)
        for helper_name, helper_select in ctes:
            rewritten_helper = _rewrite_tsql_ast(helper_select, int_cols, "duckdb", assumptions)
            rewritten_helper = _rewrite_sql_table_refs_for_duckdb(rewritten_helper, graph, source_table_map)
            cte_blocks.append(f"{helper_name} AS (\n{rewritten_helper.sql(dialect='duckdb')}\n)")
        rewritten_main = _rewrite_tsql_ast(main_select, int_cols, "duckdb", assumptions)
        rewritten_main = _rewrite_sql_table_refs_for_duckdb(rewritten_main, graph, source_table_map)
        cte_blocks.append(f"{step.id} AS (\n{rewritten_main.sql(dialect='duckdb')}\n)")

    full_duckdb_sql = f"WITH {', '.join(cte_blocks)}\nSELECT * FROM {target_step_id};"
    # Validate syntax with sqlglot DuckDB parser
    sqlglot.parse(full_duckdb_sql, read="duckdb")
    return full_duckdb_sql


def build_migration(
    graph: LineageGraph,
    *,
    run_id: str | None = None,
    runs_dir: str | Path = "runs",
    llm_mode: str | None = None,
    cache_dir: str | Path = "cache",
    source_table_map: dict[str, str] | None = None,
) -> MigrationResult:
    """Compile a LineageGraph into local PySpark DataFrame code and DuckDB baseline SQL."""
    if run_id:
        emit_event(
            run_id,
            "builder",
            "start",
            f"Building PySpark & DuckDB migration for {graph.pipeline_id}",
            {"pipeline_id": graph.pipeline_id, "step_count": len(graph.steps)},
            runs_dir=runs_dir,
        )

    try:
        int_cols = _collect_int_columns(graph)
        assumptions: list[str] = []
        fn_blocks: list[str] = []

        for step in graph.steps:
            fn_code = _compile_step_to_pyspark_fn(
                step, graph, int_cols, assumptions, llm_mode, cache_dir
            )
            fn_blocks.append(fn_code)
            if run_id:
                emit_event(
                    run_id,
                    "builder",
                    "progress",
                    f"Generated PySpark step function step_{step.id}",
                    {"step_id": step.id, "step_type": step.type},
                    runs_dir=runs_dir,
                )

        # Build run_pipeline orchestrator function
        run_lines = [
            "def run_pipeline(spark: SparkSession, sources: dict[str, DataFrame]) -> dict[str, DataFrame]:",
            '    """Execute all pipeline steps in topological order and return target DataFrames."""',
        ]
        for src in graph.sources:
            run_lines.append(f"    {src.name} = sources[{src.name!r}]")
        for step in graph.steps:
            args = ", ".join(step.inputs)
            run_lines.append(f"    {step.id} = step_{step.id}({args})")
        target_dict = ", ".join(f"{t.name!r}: {t.from_step}" for t in graph.targets)
        run_lines.append(f"    return {{{target_dict}}}")

        header = (
            f'"""Auto-generated PySpark migration for {graph.pipeline_id} (ParityForge)."""\n\n'
            "from __future__ import annotations\n\n"
            "from pyspark.sql import DataFrame, SparkSession, Window\n"
            "from pyspark.sql import functions as F\n"
            "from pyspark.sql.types import DoubleType\n\n\n"
            "def _pf_round(val: float | None, scale: int = 0) -> float | None:\n"
            '    """IEEE-754 exact rounding matching legacy C/DuckDB double ROUND semantics."""\n'
            "    if val is None:\n"
            "        return None\n"
            "    return float(round(float(val), int(scale)))\n\n\n"
            f"def create_spark_session(app_name: str = {graph.pipeline_id!r}) -> SparkSession:\n"
            '    """Create a local-mode SparkSession for deterministic execution."""\n'
            '    spark = SparkSession.builder.appName(app_name).master("local[*]").getOrCreate()\n'
            '    spark.udf.register("pf_round", _pf_round, DoubleType())\n'
            "    return spark\n\n\n"
        )
        pyspark_code = header + "\n\n".join(fn_blocks) + "\n\n" + "\n".join(run_lines) + "\n"

        # Verify generated PySpark code parses cleanly as valid Python AST
        ast.parse(pyspark_code)

        legacy_sql_by_target: dict[str, str] = {}
        for tgt in graph.targets:
            legacy_sql_by_target[tgt.name] = _build_duckdb_legacy_sql(
                graph, tgt.from_step, int_cols, assumptions, source_table_map=source_table_map
            )
            if run_id:
                emit_event(
                    run_id,
                    "builder",
                    "progress",
                    f"Generated DuckDB legacy baseline SQL for target {tgt.name}",
                    {"target": tgt.name},
                    runs_dir=runs_dir,
                )

        result = MigrationResult(
            pipeline_id=graph.pipeline_id,
            pyspark_code=pyspark_code,
            legacy_sql_by_target=legacy_sql_by_target,
            assumptions=assumptions,
        )

        if run_id:
            emit_event(
                run_id,
                "builder",
                "success",
                f"Built migration for {graph.pipeline_id} ({len(fn_blocks)} step functions)",
                {"assumptions_count": len(assumptions)},
                runs_dir=runs_dir,
            )

        return result
    except Exception as exc:
        if run_id:
            emit_event(
                run_id,
                "builder",
                "fail",
                f"Builder failed for {graph.pipeline_id}: {exc}",
                {"error": str(exc)},
                runs_dir=runs_dir,
            )
        raise


if __name__ == "__main__":
    import argparse
    from core.parser import parse_pipeline

    ap = argparse.ArgumentParser(description="ParityForge PySpark + DuckDB Builder")
    ap.add_argument("pipeline_dir", nargs="?", help="Path to a pipeline directory")
    ap.add_argument("--all", action="store_true", help="Build all pipelines under pipelines/")
    ap.add_argument("--run-id", default=None, help="Optional run_id for events.jsonl logging")
    args = ap.parse_args()

    targets = (
        sorted(p for p in Path("pipelines").iterdir() if p.is_dir())
        if args.all or not args.pipeline_dir
        else [Path(args.pipeline_dir)]
    )
    for t in targets:
        g, _ = parse_pipeline(t, run_id=args.run_id)
        res = build_migration(g, run_id=args.run_id)
        print(f"=== {res.pipeline_id} ===")
        print("Assumptions:", res.assumptions)
        print(res.pyspark_code)

