"""Thread-safe AgentEvent JSONL writer and reader for runs/<run_id>/events.jsonl."""

from __future__ import annotations

import threading
from pathlib import Path
from typing import Any

from core.schema import AgentEvent, AgentName, EventStatus

_WRITE_LOCK = threading.Lock()


def get_events_path(run_id: str, runs_dir: str | Path = "runs") -> Path:
    """Return the canonical events.jsonl path for a given run_id."""
    return Path(runs_dir) / run_id / "events.jsonl"


def emit_event(
    run_id: str,
    agent: AgentName,
    status: EventStatus,
    message: str,
    payload: dict[str, Any] | None = None,
    runs_dir: str | Path = "runs",
) -> AgentEvent:
    """Create and append an AgentEvent JSON line to runs/<run_id>/events.jsonl."""
    event = AgentEvent(
        agent=agent,
        status=status,
        message=message,
        payload=payload or {},
    )
    events_path = get_events_path(run_id, runs_dir=runs_dir)
    events_path.parent.mkdir(parents=True, exist_ok=True)
    line = event.model_dump_json() + "\n"
    with _WRITE_LOCK:
        with events_path.open("a", encoding="utf-8") as fh:
            fh.write(line)
    return event


def read_events(run_id: str, runs_dir: str | Path = "runs") -> list[AgentEvent]:
    """Read all AgentEvent records for a given run_id."""
    events_path = get_events_path(run_id, runs_dir=runs_dir)
    if not events_path.exists():
        return []
    events: list[AgentEvent] = []
    with events_path.open("r", encoding="utf-8") as fh:
        for raw_line in fh:
            stripped = raw_line.strip()
            if stripped:
                events.append(AgentEvent.model_validate_json(stripped))
    return events
