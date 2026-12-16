"""LLM gateway for ParityForge supporting Live, Ollama, and Replay modes at temperature=0."""

from __future__ import annotations

import hashlib
import json
import os
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pydantic import BaseModel


class LLMError(RuntimeError):
    """Base error raised by the ParityForge LLM gateway."""


class CacheMissError(LLMError):
    """Raised in replay mode when a prompt hash is missing from cache/."""


def _normalize_schema(json_schema: dict[str, Any] | type[BaseModel] | None) -> dict[str, Any] | None:
    if json_schema is None:
        return None
    if isinstance(json_schema, type) and issubclass(json_schema, BaseModel):
        return json_schema.model_json_schema()
    return json_schema


def compute_prompt_hash(
    system: str,
    user: str,
    json_schema: dict[str, Any] | type[BaseModel] | None = None,
) -> str:
    """Compute deterministic SHA-256 key for a (system, user, json_schema) triple."""
    payload = {
        "system": system,
        "user": user,
        "json_schema": _normalize_schema(json_schema),
    }
    canonical = json.dumps(payload, sort_keys=True, ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _resolve_mode(mode: str | None) -> str:
    chosen = (mode or os.environ.get("PARITYFORGE_LLM_MODE") or "").strip().lower()
    if chosen in {"live", "ollama", "replay"}:
        return chosen
    if any(os.environ.get(k) for k in ("PARITYFORGE_API_KEY", "OPENAI_API_KEY", "GEMINI_API_KEY")):
        return "live"
    return "replay"


def _write_cache(
    cache_path: Path,
    prompt_hash: str,
    mode: str,
    model: str,
    system: str,
    user: str,
    schema_dict: dict[str, Any] | None,
    response_text: str,
    source_type: str = "live-llm",
) -> None:
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    now_iso = datetime.now(timezone.utc).isoformat()
    record = {
        "prompt_hash": prompt_hash,
        "mode": mode,
        "model": model,
        "temperature": 0,
        "provenance": {
            "source": source_type,
            "model": model,
            "recorded_date": now_iso,
        },
        "system": system,
        "user": user,
        "json_schema": schema_dict,
        "response": response_text,
        "created_at": now_iso,
    }
    cache_path.write_text(json.dumps(record, indent=2, ensure_ascii=False), encoding="utf-8")


def get_cache_entry(
    system: str,
    user: str,
    json_schema: dict[str, Any] | type[BaseModel] | None = None,
    *,
    cache_dir: str | Path = "cache",
) -> dict[str, Any] | None:
    """Return the parsed cache record (including provenance) if present on disk."""
    schema_dict = _normalize_schema(json_schema)
    prompt_hash = compute_prompt_hash(system, user, schema_dict)
    cache_path = Path(cache_dir) / f"{prompt_hash}.json"
    if not cache_path.exists():
        return None
    return json.loads(cache_path.read_text(encoding="utf-8"))


def _post_json(url: str, body: dict[str, Any], headers: dict[str, str] | None = None, timeout: int = 60) -> dict[str, Any]:
    req_headers = {"Content-Type": "application/json", **(headers or {})}
    data = json.dumps(body).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers=req_headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise LLMError(f"HTTP {exc.code} calling {url}: {detail}") from exc
    except urllib.error.URLError as exc:
        raise LLMError(f"Network error calling {url}: {exc.reason}") from exc


def _call_live(system: str, user: str, schema_dict: dict[str, Any] | None) -> tuple[str, str]:
    api_key = os.environ.get("PARITYFORGE_API_KEY") or os.environ.get("OPENAI_API_KEY")
    gemini_key = os.environ.get("GEMINI_API_KEY")
    provider = (os.environ.get("PARITYFORGE_API_PROVIDER") or "").strip().lower()

    if provider == "gemini" or (not api_key and gemini_key):
        if not gemini_key:
            raise LLMError("GEMINI_API_KEY is required for Gemini live mode.")
        model = os.environ.get("PARITYFORGE_MODEL", "gemini-2.5-flash")
        url = (
            f"https://generativelanguage.googleapis.com/v1beta/models/{model}"
            f":generateContent?key={gemini_key}"
        )
        gen_cfg: dict[str, Any] = {"temperature": 0}
        if schema_dict is not None:
            gen_cfg["responseMimeType"] = "application/json"
        body = {
            "systemInstruction": {"parts": [{"text": system}]},
            "contents": [{"role": "user", "parts": [{"text": user}]}],
            "generationConfig": gen_cfg,
        }
        resp = _post_json(url, body)
        candidates = resp.get("candidates") or []
        if not candidates:
            raise LLMError(f"Empty Gemini response: {resp}")
        parts = candidates[0].get("content", {}).get("parts", [])
        text = "".join(p.get("text", "") for p in parts)
        return text, model

    if not api_key:
        raise LLMError("Live LLM mode requires PARITYFORGE_API_KEY, OPENAI_API_KEY, or GEMINI_API_KEY.")

    base_url = os.environ.get("PARITYFORGE_API_BASE", "https://api.openai.com/v1").rstrip("/")
    model = os.environ.get("PARITYFORGE_MODEL", "gpt-4o-mini")
    body = {
        "model": model,
        "temperature": 0,
        "messages": [
            {"role": "system", "content": system},
            {"role": "user", "content": user},
        ],
    }
    if schema_dict is not None:
        body["response_format"] = {
            "type": "json_schema",
            "json_schema": {
                "name": schema_dict.get("title", "parityforge_output"),
                "schema": schema_dict,
            },
        }
    resp = _post_json(
        f"{base_url}/chat/completions",
        body,
        headers={"Authorization": f"Bearer {api_key}"},
    )
    choices = resp.get("choices") or []
    if not choices:
        raise LLMError(f"Empty OpenAI-compatible response: {resp}")
    return choices[0]["message"]["content"], model


def _call_ollama(system: str, user: str, schema_dict: dict[str, Any] | None) -> tuple[str, str]:
    host = os.environ.get("OLLAMA_HOST", "http://localhost:11434").rstrip("/")
    model = os.environ.get("OLLAMA_MODEL", "qwen2.5-coder:7b")
    body: dict[str, Any] = {
        "model": model,
        "stream": False,
        "options": {"temperature": 0},
        "messages": [
            {"role": "system", "content": system},
            {"role": "user", "content": user},
        ],
    }
    if schema_dict is not None:
        body["format"] = schema_dict
    resp = _post_json(f"{host}/api/chat", body)
    msg = resp.get("message") or {}
    if "content" not in msg:
        raise LLMError(f"Unexpected Ollama response: {resp}")
    return msg["content"], model


def complete(
    system: str,
    user: str,
    json_schema: dict[str, Any] | type[BaseModel] | None = None,
    *,
    mode: str | None = None,
    cache_dir: str | Path = "cache",
) -> str:
    """Execute an LLM completion at temperature=0 across Live, Ollama, or Replay modes.

    Every Live and Ollama call is persisted under cache/<prompt_hash>.json.
    """
    schema_dict = _normalize_schema(json_schema)
    prompt_hash = compute_prompt_hash(system, user, schema_dict)
    cache_path = Path(cache_dir) / f"{prompt_hash}.json"
    resolved_mode = _resolve_mode(mode)

    if resolved_mode == "replay":
        if not cache_path.exists():
            raise CacheMissError(
                f"Replay cache miss for prompt hash {prompt_hash} at {cache_path}"
            )
        cached = json.loads(cache_path.read_text(encoding="utf-8"))
        return str(cached["response"])

    if cache_path.exists() and os.environ.get("PARITYFORGE_CACHE_BYPASS", "").lower() != "true":
        cached = json.loads(cache_path.read_text(encoding="utf-8"))
        return str(cached["response"])

    if resolved_mode == "ollama":
        response_text, model = _call_ollama(system, user, schema_dict)
    elif resolved_mode == "live":
        response_text, model = _call_live(system, user, schema_dict)
    else:
        raise LLMError(f"Unsupported LLM mode: {resolved_mode}")

    _write_cache(
        cache_path=cache_path,
        prompt_hash=prompt_hash,
        mode=resolved_mode,
        model=model,
        system=system,
        user=user,
        schema_dict=schema_dict,
        response_text=response_text,
        source_type="live-llm",
    )
    return response_text
