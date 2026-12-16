"""Deterministic-first SSIS (.dtsx) + T-SQL parser producing LineageGraph and Mermaid."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import sqlglot
from lxml import etree
from pydantic import BaseModel
from sqlglot import exp

from app.events import emit_event
from core.llm import CacheMissError, LLMError, complete
from core.schema import (
    ColumnSchema,
    LineageGraph,
    SourceNode,
    StepNode,
    StepType,
    TargetNode,
)

_SSIS_TYPE_MAP: dict[str, str] = {
    "wstr": "string",
    "str": "string",
    "text": "string",
    "ntext": "string",
    "i1": "tinyint",
    "i2": "smallint",
    "i4": "int",
    "i8": "bigint",
    "ui1": "tinyint",
    "ui2": "smallint",
    "ui4": "int",
    "ui8": "bigint",
    "r4": "float",
    "r8": "double",
    "numeric": "decimal(18,4)",
    "decimal": "decimal(18,4)",
    "cy": "decimal(19,4)",
    "bool": "boolean",
    "dbDate": "date",
    "dbTimeStamp": "timestamp",
    "dbTimeStamp2": "timestamp",
    "guid": "string",
}

_COMPONENT_STEP_TYPE_MAP: dict[str, StepType] = {
    "Microsoft.MergeJoin": "join",
    "Microsoft.Lookup": "join",
    "Merge Join": "join",
    "Lookup": "join",
    "Microsoft.ConditionalSplit": "filter",
    "Conditional Split": "filter",
    "Microsoft.DerivedColumn": "derive",
    "Derived Column": "derive",
    "Microsoft.Aggregate": "aggregate",
    "Aggregate": "aggregate",
    "Microsoft.SCD": "scd2",
    "Slowly Changing Dimension": "scd2",
    "Microsoft.UnionAll": "union",
    "Union All": "union",
}


class _GapResolution(BaseModel):
    sql: str
    business_rule: str


def _strip_brackets(identifier: str) -> str:
    parts = [p.strip().strip("[]") for p in identifier.split(".") if p.strip()]
    return ".".join(parts)


def _ssis_expr_to_sql(expr: str) -> str:
    """Best-effort deterministic translation of SSIS expression syntax to SQL."""
    s = expr.strip()
    # Replace SSIS type casts like (DT_DBTIMESTAMP)"2025-01-01" or (DT_DBDATE)col
    s = re.sub(r'\(DT_DBTIMESTAMP2?\)\s*("[^"]*"|\w+)', r"CAST(\1 AS TIMESTAMP)", s)
    s = re.sub(r'\(DT_DBDATE\)\s*("[^"]*"|\w+)', r"CAST(\1 AS DATE)", s)
    s = re.sub(r'\(DT_R8\)\s*(\w+)', r"CAST(\1 AS DOUBLE)", s)
    s = re.sub(r'NULL\(DT_R8\)', "CAST(NULL AS DOUBLE)", s)
    # SSIS ISNULL(x) -> (x IS NULL)
    s = re.sub(r"\bISNULL\(([^()]+)\)", r"(\1 IS NULL)", s)
    # DATEDIFF("dd", a, b) -> DATEDIFF(DAY, a, b)
    s = re.sub(r'DATEDIFF\(\s*"dd"\s*,', "DATEDIFF(DAY,", s, flags=re.IGNORECASE)
    # Double-quoted string literals -> single-quoted SQL literals
    s = re.sub(r'"([^"]*)"', r"'\1'", s)
    # Logical / comparison operators
    s = s.replace("&&", " AND ").replace("||", " OR ")
    s = s.replace("==", "=").replace("!=", "<>")
    # Ternary operator: a ? b : c (single-level deterministic conversion)
    ternary = re.match(r"^(.+?)\s*\?\s*(.+?)\s*:\s*(.+)$", s)
    if ternary and "?" not in ternary.group(2) and "?" not in ternary.group(3):
        cond, t_val, f_val = ternary.groups()
        s = f"CASE WHEN {cond.strip()} THEN {t_val.strip()} ELSE {f_val.strip()} END"
    return s


def _extract_dtsx_graph(dtsx_path: Path) -> dict[str, Any]:
    """Parse an SSIS .dtsx XML file using lxml and return structured components and paths."""
    parser = etree.XMLParser(remove_comments=True, recover=False)
    tree = etree.parse(str(dtsx_path), parser)
    root = tree.getroot()

    dts_ns = "www.microsoft.com/SqlServer/Dts"
    pipeline_id = (
        root.get(f"{{{dts_ns}}}ObjectName")
        or dtsx_path.parent.name
    )

    sources: dict[str, SourceNode] = {}
    targets: dict[str, dict[str, Any]] = {}
    components_by_name: dict[str, dict[str, Any]] = {}
    output_to_comp: dict[str, str] = {}
    input_to_comp: dict[str, str] = {}

    for comp in root.xpath(".//pipeline/components/component"):
        name = comp.get("name", "").strip()
        class_id = comp.get("componentClassID", "").strip()
        desc = comp.get("description", "").strip()

        props: dict[str, str] = {}
        for prop in comp.xpath("./properties/property"):
            pname = prop.get("name")
            if pname:
                props[pname] = (prop.text or "").strip()

        out_cols: list[dict[str, Any]] = []
        for out in comp.xpath("./outputs/output"):
            oid = out.get("id")
            if oid:
                output_to_comp[oid] = name
            out_props: dict[str, str] = {}
            for op in out.xpath("./properties/property"):
                op_name = op.get("name")
                if op_name:
                    out_props[op_name] = (op.text or "").strip()
            for col in out.xpath("./outputColumns/outputColumn"):
                c_props = {
                    p.get("name"): (p.text or "").strip()
                    for p in col.xpath("./properties/property")
                    if p.get("name")
                }
                out_cols.append(
                    {
                        "name": col.get("name", ""),
                        "dataType": col.get("dataType", "wstr"),
                        "aggregationType": col.get("aggregationType", ""),
                        "sourceColumn": col.get("sourceColumn", ""),
                        "expression": col.get("expression", "") or c_props.get("FriendlyExpression", ""),
                    }
                )
            if out_props.get("FriendlyExpression") and not out_cols:
                props.setdefault("FilterExpression", out_props["FriendlyExpression"])

        in_cols: list[str] = []
        for inp in comp.xpath("./inputs/input"):
            iid = inp.get("id")
            if iid:
                input_to_comp[iid] = name
            for col in inp.xpath("./inputColumns/inputColumn"):
                if col.get("name"):
                    in_cols.append(col.get("name", ""))

        is_source = "OLEDBSource" in class_id or desc == "OLE DB Source"
        is_dest = "OLEDBDestination" in class_id or desc == "OLE DB Destination"

        if is_source:
            raw_table = props.get("OpenRowset") or name
            table_name = _strip_brackets(raw_table)
            cols = [
                ColumnSchema(
                    name=c["name"],
                    type=_SSIS_TYPE_MAP.get(c["dataType"], c["dataType"]),
                )
                for c in out_cols
                if c["name"]
            ]
            sources[name] = SourceNode(name=name, table=table_name, columns=cols)
        elif is_dest:
            raw_target = props.get("OpenRowset") or name
            target_name = _strip_brackets(raw_target).split(".")[-1]
            targets[name] = {
                "name": target_name,
                "component_name": name,
                "columns": in_cols,
            }
        else:
            step_type = (
                _COMPONENT_STEP_TYPE_MAP.get(class_id)
                or _COMPONENT_STEP_TYPE_MAP.get(desc)
                or "derive"
            )
            components_by_name[name] = {
                "id": name,
                "type": step_type,
                "properties": props,
                "output_columns": out_cols,
                "input_columns": in_cols,
                "inputs": [],
            }

    # Wire DAG edges from <paths>
    for path_el in root.xpath(".//pipeline/paths/path"):
        start_id = path_el.get("startId", "")
        end_id = path_el.get("endId", "")
        src_comp = output_to_comp.get(start_id)
        dst_comp = input_to_comp.get(end_id)
        if not src_comp or not dst_comp:
            continue
        if dst_comp in components_by_name:
            if src_comp not in components_by_name[dst_comp]["inputs"]:
                components_by_name[dst_comp]["inputs"].append(src_comp)
        elif dst_comp in targets:
            targets[dst_comp]["from_step"] = src_comp

    # Topological sort of steps
    ordered_steps: list[dict[str, Any]] = []
    visited: set[str] = set()

    def _visit(step_id: str) -> None:
        if step_id in visited or step_id not in components_by_name:
            return
        visited.add(step_id)
        for dep in components_by_name[step_id]["inputs"]:
            _visit(dep)
        ordered_steps.append(components_by_name[step_id])

    for sid in components_by_name:
        _visit(sid)

    return {
        "pipeline_id": pipeline_id,
        "sources": sources,
        "steps": ordered_steps,
        "targets": list(targets.values()),
    }


def _extract_tsql_ctes(sql_path: Path) -> tuple[dict[str, str], dict[str, list[str]], str]:
    """Parse queries.sql with sqlglot (tsql) into named CTE SQL strings and dependency lists."""
    sql_text = sql_path.read_text(encoding="utf-8")
    statements = sqlglot.parse(sql_text, read="tsql")
    cte_sql: dict[str, str] = {}
    cte_deps: dict[str, list[str]] = {}
    final_sql = ""

    for stmt in statements:
        if stmt is None:
            continue
        with_clause = stmt.args.get("with_")
        if with_clause is not None:
            for cte in with_clause.expressions:
                alias = cte.alias_or_name
                query_expr = cte.this
                cte_sql[alias] = query_expr.sql(dialect="tsql")
                refs = [
                    _strip_brackets(t.sql(dialect="tsql"))
                    for t in query_expr.find_all(exp.Table)
                ]
                cte_deps[alias] = refs
        final_sql = stmt.sql(dialect="tsql")

    return cte_sql, cte_deps, final_sql


def _inline_helper_ctes(
    step_id: str,
    cte_sql: dict[str, str],
    cte_deps: dict[str, list[str]],
    known_nodes: set[str],
) -> str | None:
    """Return self-contained T-SQL for step_id, inlining any helper CTEs not in known_nodes."""
    if step_id not in cte_sql:
        return None

    helper_order: list[str] = []
    seen: set[str] = set()

    def _collect(node: str) -> None:
        for dep in cte_deps.get(node, []):
            dep_name = dep.split(".")[-1]
            if dep in cte_sql and dep not in known_nodes and dep not in seen:
                _collect(dep)
                seen.add(dep)
                helper_order.append(dep)
            elif dep_name in cte_sql and dep_name not in known_nodes and dep_name not in seen:
                _collect(dep_name)
                seen.add(dep_name)
                helper_order.append(dep_name)

    _collect(step_id)
    if not helper_order:
        return cte_sql[step_id]

    with_parts = ",\n".join(f"{name} AS (\n{cte_sql[name]}\n)" for name in helper_order)
    return f"WITH {with_parts}\n{cte_sql[step_id]}"


def _deterministic_step_sql_fallback(step: dict[str, Any]) -> str | None:
    """Synthesize SQL from SSIS component metadata when queries.sql lacks a matching CTE."""
    inputs = step.get("inputs", [])
    primary_input = inputs[0] if inputs else "unknown_input"
    props = step.get("properties", {})
    stype = step["type"]

    if stype == "filter" and props.get("FilterExpression"):
        where_sql = _ssis_expr_to_sql(props["FilterExpression"])
        return f"SELECT * FROM {primary_input} WHERE {where_sql}"

    if stype == "derive":
        exprs = []
        for col in step.get("output_columns", []):
            if col.get("expression") and col.get("name"):
                exprs.append(f"{_ssis_expr_to_sql(col['expression'])} AS {col['name']}")
        if exprs:
            return f"SELECT *, {', '.join(exprs)} FROM {primary_input}"

    if stype == "aggregate":
        group_cols = [c.strip() for c in props.get("GroupByColumns", "").split(",") if c.strip()]
        select_parts = list(group_cols)
        for col in step.get("output_columns", []):
            agg = col.get("aggregationType", "")
            cname = col.get("name", "")
            if agg == "GroupBy" or not cname:
                continue
            if col.get("expression"):
                select_parts.append(f"{agg.upper()}({col['expression']}) AS {cname}")
            elif agg.lower() == "countall":
                select_parts.append(f"COUNT(*) AS {cname}")
            elif col.get("sourceColumn"):
                select_parts.append(f"{agg.upper()}({col['sourceColumn']}) AS {cname}")
        if select_parts:
            gb = f" GROUP BY {', '.join(group_cols)}" if group_cols else ""
            return f"SELECT {', '.join(select_parts)} FROM {primary_input}{gb}"

    return None


def _summarize_business_rule_deterministic(step: dict[str, Any], sql_text: str) -> str:
    """Generate a concise deterministic business rule from SSIS metadata + SQL AST."""
    props = step.get("properties", {})
    if props.get("BusinessRule"):
        return props["BusinessRule"]

    stype = step["type"]
    try:
        parsed = sqlglot.parse_one(sql_text, read="tsql")
    except Exception:
        parsed = None

    if stype == "join":
        join_type = props.get("JoinType") or "JOIN"
        join_keys = props.get("JoinKeys") or ""
        return f"Combine {', '.join(step.get('inputs', []))} via {join_type} on {join_keys or 'configured keys'}."
    if stype == "filter":
        where = parsed.find(exp.Where) if parsed else None
        cond = where.this.sql(dialect="tsql") if where is not None else props.get("FilterExpression", "")
        return f"Filter rows satisfying: {cond}"
    if stype == "aggregate":
        grp = parsed.find(exp.Group) if parsed else None
        keys = ", ".join(e.sql(dialect="tsql") for e in grp.expressions) if grp else props.get("GroupByColumns", "")
        return f"Aggregate metrics grouped by ({keys})."
    if stype == "scd2":
        attrs = props.get("HistoricalAttributes", "tracked attributes")
        sentinel = props.get("SentinelEndDate", "9999-12-31 23:59:59")
        return f"Maintain SCD Type 2 history over {attrs} with open-ended sentinel {sentinel}."
    if stype == "derive":
        cols = [c["name"] for c in step.get("output_columns", []) if c.get("name")]
        if not cols and parsed is not None:
            cols = [e.alias_or_name for e in parsed.expressions if isinstance(e, exp.Alias)]
        return f"Derive computed columns: {', '.join(cols)}." if cols else "Derive transformed columns."
    return f"Execute {stype} transformation."


def _fill_gap_with_llm(
    pipeline_id: str,
    step: dict[str, Any],
    sources: dict[str, SourceNode],
    mode: str | None,
    cache_dir: str | Path,
) -> tuple[str | None, str | None]:
    """Use core.llm.complete (temperature=0, schema-only) when deterministic extraction has a gap."""
    schema_summary = {
        src.name: {"table": src.table, "columns": [c.model_dump() for c in src.columns]}
        for src in sources.values()
    }
    system = (
        "You are a senior ETL compiler engineer. Convert the provided SSIS component metadata "
        "and schema (no raw data) into valid T-SQL and a concise one-sentence business_rule. "
        "Return strict JSON matching the schema."
    )
    user = json.dumps(
        {
            "pipeline_id": pipeline_id,
            "step_id": step["id"],
            "step_type": step["type"],
            "inputs": step.get("inputs", []),
            "properties": step.get("properties", {}),
            "output_columns": step.get("output_columns", []),
            "schemas": schema_summary,
        },
        sort_keys=True,
    )
    try:
        raw = complete(system, user, json_schema=_GapResolution, mode=mode, cache_dir=cache_dir)
        data = json.loads(raw)
        resolved = _GapResolution.model_validate(data)
        return resolved.sql, resolved.business_rule
    except (CacheMissError, LLMError, json.JSONDecodeError, ValueError):
        return None, None


def to_mermaid(graph: LineageGraph) -> str:
    """Render a LineageGraph into a clean Mermaid flowchart LR diagram."""
    lines = ["flowchart LR"]
    lines.append("    subgraph Sources")
    for src in graph.sources:
        lines.append(f'        {src.name}[("{src.table}")]')
    lines.append("    end")

    lines.append("    subgraph Transformations")
    for step in graph.steps:
        label = f"{step.id}\\n({step.type})"
        lines.append(f'        {step.id}["{label}"]')
    lines.append("    end")

    lines.append("    subgraph Targets")
    for tgt in graph.targets:
        lines.append(f'        {tgt.name}[("{tgt.name}")]')
    lines.append("    end")

    for step in graph.steps:
        for inp in step.inputs:
            lines.append(f"    {inp} --> {step.id}")

    for tgt in graph.targets:
        lines.append(f"    {tgt.from_step} --> {tgt.name}")

    return "\n".join(lines)


def parse_pipeline(
    pipeline_dir: str | Path,
    *,
    run_id: str | None = None,
    runs_dir: str | Path = "runs",
    llm_mode: str | None = None,
    cache_dir: str | Path = "cache",
) -> tuple[LineageGraph, str]:
    """Parse package.dtsx (lxml) and queries.sql (sqlglot) into (LineageGraph, mermaid_diagram)."""
    pdir = Path(pipeline_dir)
    dtsx_path = pdir / "package.dtsx"
    sql_path = pdir / "queries.sql"

    if not dtsx_path.exists():
        raise FileNotFoundError(f"Missing SSIS package: {dtsx_path}")

    if run_id:
        emit_event(
            run_id,
            "parser",
            "start",
            f"Parsing pipeline from {pdir.name}",
            {"pipeline_dir": str(pdir)},
            runs_dir=runs_dir,
        )

    try:
        dtsx_data = _extract_dtsx_graph(dtsx_path)
        pipeline_id: str = dtsx_data["pipeline_id"]
        sources_map: dict[str, SourceNode] = dtsx_data["sources"]

        cte_sql: dict[str, str] = {}
        cte_deps: dict[str, list[str]] = {}
        if sql_path.exists():
            cte_sql, cte_deps, _ = _extract_tsql_ctes(sql_path)

        known_nodes: set[str] = set(sources_map.keys()) | {s["id"] for s in dtsx_data["steps"]}
        step_nodes: list[StepNode] = []

        for step in dtsx_data["steps"]:
            sid = step["id"]
            sql_frag = _inline_helper_ctes(sid, cte_sql, cte_deps, known_nodes)
            used_llm = False

            if not sql_frag:
                sql_frag = _deterministic_step_sql_fallback(step)

            if not sql_frag:
                llm_sql, llm_rule = _fill_gap_with_llm(
                    pipeline_id, step, sources_map, llm_mode, cache_dir
                )
                if llm_sql:
                    sql_frag = llm_sql
                    used_llm = True
                    step.setdefault("properties", {})["BusinessRule"] = llm_rule or ""

            if not sql_frag:
                raise ValueError(f"Could not extract SQL for step '{sid}' in {pipeline_id}")

            rule = _summarize_business_rule_deterministic(step, sql_frag)
            step_nodes.append(
                StepNode(
                    id=sid,
                    type=step["type"],
                    inputs=step["inputs"],
                    sql=sql_frag,
                    business_rule=rule,
                )
            )
            if run_id:
                emit_event(
                    run_id,
                    "parser",
                    "progress",
                    f"Parsed step {sid} ({step['type']})",
                    {"step_id": sid, "used_llm": used_llm},
                    runs_dir=runs_dir,
                )

        target_nodes = [
            TargetNode(
                name=t["name"],
                from_step=t.get("from_step", step_nodes[-1].id if step_nodes else ""),
                columns=t.get("columns", []),
            )
            for t in dtsx_data["targets"]
        ]

        graph = LineageGraph(
            pipeline_id=pipeline_id,
            sources=list(sources_map.values()),
            steps=step_nodes,
            targets=target_nodes,
        )
        mermaid = to_mermaid(graph)

        if run_id:
            emit_event(
                run_id,
                "parser",
                "success",
                f"Parsed {pipeline_id}: {len(graph.sources)} sources, {len(graph.steps)} steps, {len(graph.targets)} targets",
                {"pipeline_id": pipeline_id},
                runs_dir=runs_dir,
            )

        return graph, mermaid
    except Exception as exc:
        if run_id:
            emit_event(
                run_id,
                "parser",
                "fail",
                f"Parser failed for {pdir.name}: {exc}",
                {"error": str(exc)},
                runs_dir=runs_dir,
            )
        raise


if __name__ == "__main__":
    import argparse

    ap = argparse.ArgumentParser(description="ParityForge SSIS + T-SQL Parser")
    ap.add_argument("pipeline_dir", nargs="?", help="Path to a pipeline directory")
    ap.add_argument("--all", action="store_true", help="Parse all pipelines under pipelines/")
    ap.add_argument("--run-id", default=None, help="Optional run_id for events.jsonl logging")
    args = ap.parse_args()

    targets = (
        sorted(p for p in Path("pipelines").iterdir() if p.is_dir())
        if args.all or not args.pipeline_dir
        else [Path(args.pipeline_dir)]
    )
    for t in targets:
        g, mmd = parse_pipeline(t, run_id=args.run_id)
        print(f"=== {g.pipeline_id} ===")
        print(g.model_dump_json(indent=2))
        print(mmd)

