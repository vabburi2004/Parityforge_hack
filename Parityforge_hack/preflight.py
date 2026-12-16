"""ParityForge Release Preflight Checker — verifies runtime, engines, data, and offline Demo mode."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import urllib.request
from pathlib import Path

from verify.datagen import DATASET_FILE_MAP
from verify.runner import _find_duckdb_cli, _find_java_home


def _port_is_free(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            s.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        try:
            s.bind(("127.0.0.1", port))
            return True
        except OSError:
            return False


def find_available_port(preferred: int = 8501, span: int = 10) -> int | None:
    for p in range(preferred, preferred + span):
        if _port_is_free(p):
            return p
    return None


def _check_demo_mode_offline() -> tuple[bool, str]:
    """Explicitly prove Demo mode runs with NO Java, Spark, DuckDB, network, or API keys."""
    script = """
import os, sys, urllib.request
from pathlib import Path

# Block Java, Spark, DuckDB, API keys, and outbound network inside this isolated check
os.environ["JAVA_HOME"] = ""
os.environ["PARITYFORGE_API_KEY"] = ""
os.environ["OPENAI_API_KEY"] = ""
os.environ["GEMINI_API_KEY"] = ""
os.environ["PARITYFORGE_LLM_MODE"] = "replay"

for blocked in ("pyspark", "duckdb"):
    sys.modules[blocked] = None

def _no_net(*args, **kwargs):
    raise RuntimeError("Network disabled in Demo mode check")
urllib.request.urlopen = _no_net

from core.parser import parse_pipeline
from core.schema import LineageGraph
from verify.report import ParityReport, render_report_html
from app.events import read_events

g, mmd = parse_pipeline("pipelines/pipeline_b_account_risk_scd2", llm_mode="replay")
demo_dir = Path("runs/demo_set/demo_flaw_b")
rep = ParityReport.model_validate_json((demo_dir / "parity_report.json").read_text(encoding="utf-8"))
lin = LineageGraph.model_validate_json((demo_dir / "lineage.json").read_text(encoding="utf-8"))
evs = read_events("demo_flaw_b", runs_dir="runs/demo_set")
code = (demo_dir / "migrated_pipeline.py").read_text(encoding="utf-8")
sql = (demo_dir / "legacy_dim_account_risk_scd2.sql").read_text(encoding="utf-8")
html = render_report_html(rep, lineage=lin, legacy_sql_by_target={"dim_account_risk_scd2": sql}, pyspark_code=code)
assert rep.passed and len(evs) > 0 and "PARITY ACHIEVED" in html
print(f"offline_ok score={rep.confidence_score} events={len(evs)}")
"""
    proc = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=30)
    if proc.returncode == 0 and "offline_ok" in proc.stdout:
        return True, proc.stdout.strip()
    return False, (proc.stderr or proc.stdout).strip()[:300]


def run_preflight(*, demo_only: bool = False) -> bool:
    results: list[tuple[str, bool, str, str]] = []

    def add(name: str, ok: bool, detail: str, hint: str = "") -> None:
        results.append((name, ok, detail, hint))

    # 1. Python 3.11 & venv
    v = sys.version_info
    in_venv = sys.prefix != sys.base_prefix
    py_ok = (v.major == 3 and v.minor == 11) and in_venv
    add(
        "Python 3.11 + venv",
        py_ok,
        f"Python {v.major}.{v.minor}.{v.micro} (venv={in_venv})",
        "Activate .venv built with Python 3.11 (run `make setup`).",
    )

    # 2. Required packages import cleanly
    pkgs = ["lxml.etree", "sqlglot", "pydantic", "pyarrow", "pyspark", "pytest", "streamlit"]
    missing = []
    for mod in pkgs:
        try:
            __import__(mod)
        except Exception as exc:
            missing.append(f"{mod} ({exc})")
    add(
        "Required packages",
        len(missing) == 0,
        "All 7 packages imported cleanly" if not missing else f"Failed: {', '.join(missing)}",
        "Run `.venv\\Scripts\\python.exe -m pip install -r requirements.txt`.",
    )

    # 3. Java 17
    java_home = _find_java_home()
    add(
        "Java 17",
        java_home is not None,
        java_home or "Not found",
        "Install Eclipse Temurin JDK 17 (`winget install EclipseAdoptium.Temurin.17.JDK`).",
    )

    # 4. DuckDB (Python or CLI fallback)
    duck_ok = False
    duck_detail = ""
    try:
        import duckdb  # type: ignore
        con = duckdb.connect()
        con.execute("SELECT 1").fetchall()
        con.close()
        duck_ok = True
        duck_detail = "Python duckdb module OK"
    except Exception:
        cli = _find_duckdb_cli()
        if cli:
            proc = subprocess.run([cli, ":memory:", "-c", "SELECT 1;"], capture_output=True, text=True, timeout=15)
            duck_ok = proc.returncode == 0
            duck_detail = f"DuckDB CLI OK ({cli})" if duck_ok else f"CLI error: {proc.stderr}"
        else:
            duck_detail = "Neither Python duckdb nor duckdb CLI available"
    add(
        "DuckDB engine",
        duck_ok,
        duck_detail,
        "Install DuckDB CLI (`winget install DuckDB.cli`) or fix duckdb wheel.",
    )

    # 5. PySpark local session
    if demo_only:
        add("PySpark local session", True, "Skipped in --demo-only fast mode", "")
    else:
        env = os.environ.copy()
        if java_home:
            env["JAVA_HOME"] = java_home
            env["PATH"] = f"{java_home}\\bin;{env.get('PATH', '')}"
        env["PYSPARK_PYTHON"] = sys.executable
        env["PYSPARK_DRIVER_PYTHON"] = sys.executable
        spark_code = (
            "from pyspark.sql import SparkSession; "
            "s = SparkSession.builder.master('local[1]').appName('preflight').getOrCreate(); "
            "s.sparkContext.setLogLevel('ERROR'); "
            "print('SPARK_OK', s.version, s.range(2).count()); s.stop()"
        )
        try:
            sp = subprocess.run([sys.executable, "-c", spark_code], capture_output=True, text=True, env=env, timeout=60)
            spark_ok = sp.returncode == 0 and "SPARK_OK" in sp.stdout
            ok_lines = [ln for ln in sp.stdout.splitlines() if "SPARK_OK" in ln]
            spark_detail = ok_lines[-1].strip() if (spark_ok and ok_lines) else (sp.stderr or sp.stdout).strip()[-220:]
        except Exception as exc:
            spark_ok = False
            spark_detail = str(exc)
        add(
            "PySpark local session",
            spark_ok,
            spark_detail,
            "Ensure Java 17 is installed and local loopback sockets are permitted.",
        )

    # 6. Datasets present
    missing_ds = [str(p) for p in DATASET_FILE_MAP.values() if not p.exists()]
    add(
        "Datasets present",
        len(missing_ds) == 0,
        f"All {len(DATASET_FILE_MAP)} CSV files found" if not missing_ds else f"Missing: {', '.join(missing_ds)}",
        "Restore datasets/dataset-1, dataset-2, dataset-3 CSV files.",
    )

    # 7. Cache & curated runs/demo_set present
    cache_cnt = len(list(Path("cache").glob("*.json"))) if Path("cache").exists() else 0
    demo_cnt = (
        len([d for d in Path("runs/demo_set").iterdir() if d.is_dir() and (d / "parity_report.json").exists()])
        if Path("runs/demo_set").exists()
        else 0
    )
    add(
        "Cache & demo_set folders",
        cache_cnt >= 6 and demo_cnt >= 4,
        f"cache={cache_cnt} entries, runs/demo_set={demo_cnt} curated runs",
        "Populate cache/ and runs/demo_set/ before running Demo mode.",
    )

    # 8. Port 8501 availability
    p8501 = _port_is_free(8501)
    alt = find_available_port(8501, 10)
    add(
        "Port 8501 free",
        p8501,
        "Port 8501 available" if p8501 else f"Port 8501 busy (next free: {alt})",
        f"Stop existing process on 8501 or launch Streamlit on port {alt or 8502}.",
    )

    # 9. Disk space (>= 1 GB)
    free_gb = shutil.disk_usage(".").free / (1024 ** 3)
    add(
        "Disk space (>=1 GB)",
        free_gb >= 1.0,
        f"{free_gb:.2f} GB free",
        "Free up at least 1 GB of disk space for Parquet temp files.",
    )

    # 10. Demo mode offline without Java/Spark/DuckDB/network/API key
    demo_ok, demo_detail = _check_demo_mode_offline()
    add(
        "Demo mode offline check",
        demo_ok,
        demo_detail,
        "Verify runs/demo_set/demo_flaw_b artifacts and core/parser.py.",
    )

    print("=== ParityForge Preflight Check ===")
    all_passed = True
    for name, ok, detail, hint in results:
        tag = "PASS" if ok else "FAIL"
        # Port 8501 busy is a warning/hint if an alternate free port exists when --demo-only is used
        if not ok and name == "Port 8501 free" and alt is not None and demo_only:
            tag = "WARN"
        elif not ok:
            all_passed = False
        print(f"[{tag}] {name:<25} | {detail}")
        if not ok and hint:
            print(f"       Fix hint: {hint}")

    return all_passed


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="ParityForge Preflight Checker")
    ap.add_argument("--demo-only", action="store_true", help="Fast preflight for offline Demo launch")
    args = ap.parse_args()
    ok = run_preflight(demo_only=args.demo_only)
    sys.exit(0 if ok else 1)
