"""Failure-mode and release-gate tests for ParityForge (offline, bad inputs, port collision, metrics)."""

from __future__ import annotations

import json
import socket
import urllib.request
from pathlib import Path

import pytest

from core.llm import complete
from core.parser import parse_pipeline
from preflight import find_available_port, run_preflight
from verify.report import ParityReport


def test_curated_demo_set_no_double_counting_and_static_html() -> None:
    demo_dir = Path("runs/demo_set")
    expected = ["demo_clean_a", "demo_clean_b", "demo_clean_c", "demo_flaw_b"]
    for name in expected:
        rdir = demo_dir / name
        assert (rdir / "parity_report.json").exists()
        html_file = rdir / "parity_report.html"
        assert html_file.exists()
        html_txt = html_file.read_text(encoding="utf-8")
        assert "http://" not in html_txt and "https://" not in html_txt
        assert "PARITY ACHIEVED" in html_txt

    # Verify _load_real_portfolio_metrics from app/streamlit_app.py matches exact curated runs
    import app.streamlit_app as ui_mod

    m = ui_mod._load_real_portfolio_metrics(demo_dir)
    assert m["pipelines_migrated"] == 3
    assert m["runs_completed"] == 4
    assert m["tier_checks"] == 12
    assert m["edge_cases_covered"] == 22
    assert m["fix_iterations"] == 1
    assert m["rows_verified"] == 185757


def test_missing_or_corrupted_run_folder_handled_gracefully(tmp_path: Path) -> None:
    import app.streamlit_app as ui_mod

    # Empty runs directory -> zero counts, no exceptions
    m_empty = ui_mod._load_real_portfolio_metrics(tmp_path / "missing_runs")
    assert m_empty["pipelines_migrated"] == 0
    assert m_empty["runs_completed"] == 0

    # Corrupted run directory -> _load_run_artifacts returns None cleanly
    bad_run = tmp_path / "corrupt_run"
    bad_run.mkdir()
    (bad_run / "parity_report.json").write_text("{not valid json", encoding="utf-8")
    assert ui_mod._load_run_artifacts(bad_run) is None


def test_bad_dtsx_fails_cleanly_without_hanging(tmp_path: Path) -> None:
    bad_dir = tmp_path / "bad_pkg"
    bad_dir.mkdir()
    (bad_dir / "package.dtsx").write_text("<not><valid", encoding="utf-8")
    with pytest.raises(Exception):
        parse_pipeline(bad_dir)


def test_replay_mode_works_with_network_disabled_and_no_api_key(monkeypatch: pytest.MonkeyPatch) -> None:
    for var in ("PARITYFORGE_API_KEY", "OPENAI_API_KEY", "GEMINI_API_KEY"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("PARITYFORGE_LLM_MODE", "replay")

    def _blocked_net(*args, **kwargs):
        raise RuntimeError("Network disabled")

    monkeypatch.setattr(urllib.request, "urlopen", _blocked_net)

    # Load a cached prompt and replay it cleanly with zero network
    sample_cache = sorted(Path("cache").glob("*.json"))[0]
    rec = json.loads(sample_cache.read_text(encoding="utf-8"))
    assert rec["provenance"]["source"] in ("authored-fixture", "live-llm")
    out = complete(
        rec["system"],
        rec["user"],
        json_schema=rec.get("json_schema"),
        mode="replay",
        cache_dir="cache",
    )
    assert out == rec["response"]


def test_port_collision_selects_next_free_port() -> None:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    sock.listen(1)
    busy_port = sock.getsockname()[1]
    try:
        chosen = find_available_port(preferred=busy_port, span=5)
        assert chosen is not None and chosen != busy_port
    finally:
        sock.close()


def test_preflight_demo_only_passes() -> None:
    assert run_preflight(demo_only=True) is True
