"""Tests for HTML report export and Streamlit app syntax/helpers."""

from __future__ import annotations

import ast
from pathlib import Path

from verify.report import export_run_html_report


def test_export_html_report_for_demo_flaw(tmp_path: Path) -> None:
    src = Path("runs/demo_set/demo_flaw_b")
    assert (src / "parity_report.json").exists()
    # Export into runs/demo_set/demo_flaw_b/parity_report.html and verify self-contained HTML
    out = export_run_html_report(src)
    assert out.exists()
    html_text = out.read_text(encoding="utf-8")
    assert "PARITY ACHIEVED" in html_text
    assert "98.00 / 100" in html_text
    assert "TIMESTAMPADD(SECOND, -1" in html_text
    assert "http://" not in html_text and "https://" not in html_text


def test_streamlit_app_ast_and_no_pandas_dependency() -> None:
    code = Path("app/streamlit_app.py").read_text(encoding="utf-8")
    ast.parse(code)
    assert "import pandas" not in code
    assert "we don\\'t ask you to trust the migration. We prove it." in code
