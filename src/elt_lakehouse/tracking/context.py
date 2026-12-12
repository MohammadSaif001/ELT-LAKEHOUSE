import contextvars
import json
import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from elt_lakehouse.spark.common.paths import PIPELINE_STATUS_FILE

EVENTS_FILES: Path = Path(PIPELINE_STATUS_FILE)

_tracking_ctx: contextvars.ContextVar[dict[str, Any] | None] = contextvars.ContextVar(
    "elt_tracking_context",
    default=None,
)


def bind_context(**kwargs: str | None) -> None:
    context = _tracking_ctx.get()
    if context is None:
        context = {}
    current = dict(context)
    for key, value in kwargs.items():
        current[key] = "-" if value is None else value
    _tracking_ctx.set(current)


def get_context() -> dict[str, Any]:
    context = _tracking_ctx.get()
    if context is None:
        context = {}
        _tracking_ctx.set(context)
    return context


class TrackingIdFilter(logging.Filter):
    """Injects on immutable tracking event to metadata/pipeline_state/run_events.jsonl"""

    def filter(self, record: logging.LogRecord) -> bool:
        ctx = get_context()
        record.run_id = ctx.get("run_id", "-")
        record.batch_id = ctx.get("batch_id", "-")
        record.execution_id = ctx.get("execution_id", "-")
        record.stage = ctx.get("stage", "-")
        return True


def emit_event(event_type: str, **fields: Any) -> None:
    ctx = get_context()
    payload = {
        "event_ts": datetime.now(UTC).isoformat(),
        "event_type": event_type,
        "run_id": ctx.get("run_id", "-"),
        "batch_id": ctx.get("batch_id", "-"),
        "execution_id": ctx.get("execution_id", "-"),
        "stage": ctx.get("stage", "-"),
        **fields,
    }

    EVENTS_FILES.parent.mkdir(parents=True, exist_ok=True)
    with open(EVENTS_FILES, "a", encoding="utf-8") as file:
        file.write(json.dumps(payload, default=str) + "\n")


def get_latest_stage_event(stage: str, event_type: str) -> dict[str, Any] | None:
    if not EVENTS_FILES.is_file():
        raise FileNotFoundError(f"Events file not found: {EVENTS_FILES}")

    with open(EVENTS_FILES, "r", encoding="utf-8") as file:
        lines = [json.loads(line) for line in file if line.strip()]

    for event in reversed(lines):
        if not isinstance(event, dict):
            raise TypeError(f"Invalid event line: {event}")
        if (
            event.get("stage") == stage
            and event.get("event_type") == event_type
            and event.get("batch_id") not in (None, "-")
        ):
            return event
    return None


def event_has_succeeded(batch_id: str | None, stage: str) -> bool:
    if not batch_id or batch_id == "-":
        return False

    events_file = Path(EVENTS_FILES)
    if not events_file.exists():
        return False

    with open(EVENTS_FILES, "r", encoding="utf-8") as file:
        lines = [line.strip() for line in file if line.strip()]

    for event in reversed(lines):
        try:
            event = json.loads(event)
        except json.JSONDecodeError:
            continue
        if not isinstance(event, dict):
            continue
        if (
            event.get("stage") == stage
            and event.get("batch_id") == batch_id
            and event.get("event_type") == "STAGE_SUCCEEDED"
        ):
            return True
    return False
