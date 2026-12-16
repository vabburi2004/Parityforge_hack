"""Dual execution runner for DuckDB legacy baseline SQL and isolated PySpark subprocesses."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import BaseModel, Field

from core.schema import SourceNode


class EngineRunResult(BaseModel):
    """Execution result from either DuckDB legacy baseline or PySpark migrated code."""

    engine: str
    passed: bool
    runtime_s: float
    rows_by_target: dict[str, list[dict[str, Any]]] = Field(default_factory=dict)
    row_counts: dict[str, int] = Field(default_factory=dict)
    error: str | None = None


def _find_duckdb_cli() -> str | None:
    exe = shutil.which("duckdb")
    if exe:
        return exe
    winget_root = Path(os.environ.get("LOCALAPPDATA", "")) / "Microsoft" / "WinGet" / "Packages"
    if winget_root.exists():
        for match in winget_root.glob("DuckDB.cli_*/**/duckdb.exe"):
            return str(match)
    return None


def _find_java_home() -> str | None:
    if os.environ.get("JAVA_HOME") and Path(os.environ["JAVA_HOME"], "bin", "java.exe").exists():
        return os.environ["JAVA_HOME"]
    adoptium = Path("C:/Program Files/Eclipse Adoptium")
    if adoptium.exists():
        for d in sorted(adoptium.iterdir(), reverse=True):
            if (d / "bin" / "java.exe").exists():
                return str(d)
    return None


def _build_duckdb_setup_sql(sources: list[SourceNode], parquet_paths: dict[str, Path]) -> str:
    stmts: list[str] = []
    schemas_seen: set[str] = set()
    for src in sources:
        p = parquet_paths[src.name].resolve().as_posix()
        if "." in src.table:
            schema_name, tbl_name = src.table.split(".", 1)
            if schema_name not in schemas_seen:
                stmts.append(f'CREATE SCHEMA IF NOT EXISTS "{schema_name}";')
                schemas_seen.add(schema_name)
            stmts.append(
                f'CREATE OR REPLACE VIEW "{schema_name}"."{tbl_name}" AS SELECT * FROM read_parquet(\'{p}\');'
            )
        stmts.append(
            f'CREATE OR REPLACE VIEW "{src.name}" AS SELECT * FROM read_parquet(\'{p}\');'
        )
    return "\n".join(stmts)


def run_duckdb_baseline(
    legacy_sql_by_target: dict[str, str],
    sources: list[SourceNode],
    parquet_paths: dict[str, Path],
    *,
    timeout_s: int = 120,
) -> EngineRunResult:
    """Execute legacy_sql_by_target in DuckDB (Python API or DuckDB CLI fallback)."""
    t0 = time.perf_counter()
    setup_sql = _build_duckdb_setup_sql(sources, parquet_paths)

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp = Path(tmpdir)
        out_files: dict[str, Path] = {
            tgt: tmp / f"{tgt}.parquet" for tgt in legacy_sql_by_target
        }

        # Prefer Python duckdb module if native extension loads cleanly
        use_cli = False
        try:
            import duckdb  # type: ignore
            con = duckdb.connect()
            con.execute(setup_sql)
            for tgt, sql_stmt in legacy_sql_by_target.items():
                clean_sql = sql_stmt.strip().rstrip(";")
                out_p = out_files[tgt].as_posix()
                con.execute(f"COPY ({clean_sql}) TO '{out_p}' (FORMAT PARQUET);")
            con.close()
        except Exception as exc:
            # Fallback to DuckDB CLI when native Python _duckdb.pyd is blocked by host policy
            cli = _find_duckdb_cli()
            if cli is None:
                return EngineRunResult(
                    engine="duckdb",
                    passed=False,
                    runtime_s=round(time.perf_counter() - t0, 4),
                    error=f"DuckDB Python import failed ({exc}) and duckdb CLI not found.",
                )
            use_cli = True
            sql_script_parts = [setup_sql]
            for tgt, sql_stmt in legacy_sql_by_target.items():
                clean_sql = sql_stmt.strip().rstrip(";")
                out_p = out_files[tgt].resolve().as_posix()
                sql_script_parts.append(f"COPY ({clean_sql}) TO '{out_p}' (FORMAT PARQUET);")
            script_path = tmp / "run_baseline.sql"
            script_path.write_text("\n".join(sql_script_parts) + "\n", encoding="utf-8")

            proc = subprocess.run(
                [cli, "-bail", "-init", str(script_path), ":memory:", "-c", "SELECT 1;"],
                capture_output=True,
                text=True,
                timeout=timeout_s,
            )
            if proc.returncode != 0:
                return EngineRunResult(
                    engine="duckdb",
                    passed=False,
                    runtime_s=round(time.perf_counter() - t0, 4),
                    error=f"DuckDB CLI error (rc={proc.returncode}): {proc.stderr or proc.stdout}",
                )

        rows_by_target: dict[str, list[dict[str, Any]]] = {}
        row_counts: dict[str, int] = {}
        for tgt, out_p in out_files.items():
            tbl = pq.read_table(out_p)
            rows = tbl.to_pylist()
            rows_by_target[tgt] = rows
            row_counts[tgt] = len(rows)

        _ = use_cli
        return EngineRunResult(
            engine="duckdb",
            passed=True,
            runtime_s=round(time.perf_counter() - t0, 4),
            rows_by_target=rows_by_target,
            row_counts=row_counts,
        )


_PYSPARK_SUBPROCESS_HARNESS = '''
import importlib.util
import json
import sys
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path


def _json_safe(val):
    if val is None:
        return None
    if isinstance(val, bool):
        return val
    if isinstance(val, int):
        return val
    if isinstance(val, (float, Decimal)):
        return float(val)
    if isinstance(val, datetime):
        return val.replace(tzinfo=None, microsecond=0).isoformat(sep=" ")
    if isinstance(val, date):
        return val.isoformat()
    return str(val)


def main():
    cfg = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
    spec = importlib.util.spec_from_file_location("migrated_pipeline", cfg["code_path"])
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    spark = mod.create_spark_session()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        source_dfs = {}
        for name, pq_path in cfg["sources"].items():
            source_dfs[name] = spark.read.parquet(pq_path)

        out_dfs = mod.run_pipeline(spark, source_dfs)
        out_dir = Path(cfg["out_dir"])
        out_dir.mkdir(parents=True, exist_ok=True)
        for tgt, df in out_dfs.items():
            from pyspark.sql import functions as F
            from pyspark.sql.types import TimestampType

            cols = df.columns
            safe_df = df
            for field in safe_df.schema.fields:
                if isinstance(field.dataType, TimestampType):
                    safe_df = safe_df.withColumn(
                        field.name, F.date_format(F.col(field.name), "yyyy-MM-dd HH:mm:ss")
                    )
            collected = safe_df.collect()
            rows = [
                {col_name: _json_safe(row[idx]) for idx, col_name in enumerate(cols)}
                for row in collected
            ]
            (out_dir / f"{tgt}.json").write_text(json.dumps(rows), encoding="utf-8")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
'''


def run_pyspark_migration(
    pyspark_code: str,
    parquet_paths: dict[str, Path],
    *,
    timeout_s: int = 180,
) -> EngineRunResult:
    """Execute migrated PySpark code in an isolated local SparkSession subprocess with timeout."""
    t0 = time.perf_counter()
    env = os.environ.copy()
    java_home = _find_java_home()
    if java_home:
        env["JAVA_HOME"] = java_home
        env["PATH"] = f"{java_home}\\bin;{env.get('PATH', '')}"
    env["PYSPARK_PYTHON"] = sys.executable
    env["PYSPARK_DRIVER_PYTHON"] = sys.executable

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp = Path(tmpdir)
        code_path = tmp / "migrated_pipeline.py"
        harness_path = tmp / "spark_harness.py"
        cfg_path = tmp / "cfg.json"
        out_dir = tmp / "outputs"

        code_path.write_text(pyspark_code, encoding="utf-8")
        harness_path.write_text(_PYSPARK_SUBPROCESS_HARNESS, encoding="utf-8")
        cfg_path.write_text(
            json.dumps(
                {
                    "code_path": str(code_path),
                    "sources": {k: str(v.resolve()) for k, v in parquet_paths.items()},
                    "out_dir": str(out_dir),
                }
            ),
            encoding="utf-8",
        )

        try:
            proc = subprocess.run(
                [sys.executable, str(harness_path), str(cfg_path)],
                capture_output=True,
                text=True,
                env=env,
                timeout=timeout_s,
            )
        except subprocess.TimeoutExpired:
            return EngineRunResult(
                engine="pyspark",
                passed=False,
                runtime_s=round(time.perf_counter() - t0, 4),
                error=f"PySpark subprocess timed out after {timeout_s}s.",
            )

        if proc.returncode != 0:
            err_msg = (proc.stderr or proc.stdout or "").strip()
            return EngineRunResult(
                engine="pyspark",
                passed=False,
                runtime_s=round(time.perf_counter() - t0, 4),
                error=f"PySpark subprocess failed (rc={proc.returncode}):\n{err_msg[-3000:]}",
            )

        rows_by_target: dict[str, list[dict[str, Any]]] = {}
        row_counts: dict[str, int] = {}
        for json_file in sorted(out_dir.glob("*.json")):
            tgt = json_file.stem
            rows = json.loads(json_file.read_text(encoding="utf-8"))
            rows_by_target[tgt] = rows
            row_counts[tgt] = len(rows)

        return EngineRunResult(
            engine="pyspark",
            passed=True,
            runtime_s=round(time.perf_counter() - t0, 4),
            rows_by_target=rows_by_target,
            row_counts=row_counts,
        )
