"""Tests for core.llm gateway (Replay, Live, Ollama, temperature=0, caching)."""

from __future__ import annotations

import io
import json
from pathlib import Path
from unittest.mock import patch

import pytest
from pydantic import BaseModel

from core.llm import CacheMissError, complete, compute_prompt_hash


class _DummySchema(BaseModel):
    sql: str
    business_rule: str


class _FakeHTTPResponse:
    def __init__(self, payload: dict) -> None:
        self._buf = io.BytesIO(json.dumps(payload).encode("utf-8"))

    def read(self) -> bytes:
        return self._buf.read()

    def __enter__(self) -> _FakeHTTPResponse:
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        return None


def test_replay_cache_hit_and_miss(tmp_path: Path) -> None:
    system = "sys prompt"
    user = "user prompt"
    h = compute_prompt_hash(system, user, _DummySchema)
    cache_file = tmp_path / f"{h}.json"
    cache_file.write_text(
        json.dumps({"prompt_hash": h, "temperature": 0, "response": '{"sql":"SELECT 1","business_rule":"ok"}'}),
        encoding="utf-8",
    )

    out = complete(system, user, json_schema=_DummySchema, mode="replay", cache_dir=tmp_path)
    assert '"SELECT 1"' in out

    with pytest.raises(CacheMissError):
        complete(system, "uncached user prompt", json_schema=_DummySchema, mode="replay", cache_dir=tmp_path)


def test_live_mode_forces_temp_zero_and_writes_cache(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PARITYFORGE_API_KEY", "sk-test-dummy")
    captured_bodies: list[dict] = []

    def fake_urlopen(req, timeout=60):
        captured_bodies.append(json.loads(req.data.decode("utf-8")))
        return _FakeHTTPResponse({"choices": [{"message": {"content": "cached live reply"}}]})

    with patch("core.llm.urllib.request.urlopen", side_effect=fake_urlopen):
        resp = complete("sys", "usr", mode="live", cache_dir=tmp_path)

    assert resp == "cached live reply"
    assert len(captured_bodies) == 1
    assert captured_bodies[0]["temperature"] == 0

    # Subsequent replay mode must serve the recorded cache without any network call
    replayed = complete("sys", "usr", mode="replay", cache_dir=tmp_path)
    assert replayed == "cached live reply"


def test_ollama_mode_forces_temp_zero_and_writes_cache(tmp_path: Path) -> None:
    captured_bodies: list[dict] = []

    def fake_urlopen(req, timeout=60):
        captured_bodies.append(json.loads(req.data.decode("utf-8")))
        return _FakeHTTPResponse({"message": {"content": "ollama reply"}})

    with patch("core.llm.urllib.request.urlopen", side_effect=fake_urlopen):
        resp = complete("sys-o", "usr-o", mode="ollama", cache_dir=tmp_path)

    assert resp == "ollama reply"
    assert captured_bodies[0]["options"]["temperature"] == 0
    assert complete("sys-o", "usr-o", mode="replay", cache_dir=tmp_path) == "ollama reply"
