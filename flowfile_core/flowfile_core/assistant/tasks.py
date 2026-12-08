"""The assistant's task rows: written when a request arrives, started, finished with the flow behind the answer, and
read back by their owner only.

The result rows go into ``result_json`` with ``result_expires_at`` 24 hours ahead, in the same write; :func:`read`
checks that time itself, since the sweep runs only at startup.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy.orm import Session

from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import AssistantScratchFlow, AssistantTask

RESULT_HOURS = 24


def _now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def create(
    db: Session, *, owner_id: int, kind: str, request: dict[str, Any], provider: str | None, model: str | None
) -> AssistantTask:
    """A queued task from the app, written on the caller's session and committed."""
    task = AssistantTask(
        kind=kind,
        status="queued",
        owner_id=owner_id,
        source="app",
        request_json=json.dumps(request),
        provider=provider,
        model=model,
    )
    db.add(task)
    db.commit()
    db.refresh(task)
    return task


def start(task_id: int) -> None:
    with get_db_context() as db:
        db.query(AssistantTask).filter(AssistantTask.id == task_id).update(
            {AssistantTask.status: "running", AssistantTask.started_at: _now()}, synchronize_session=False
        )
        db.commit()


def finish(
    task_id: int,
    *,
    outcome: str,
    state: dict[str, Any],
    result: dict[str, Any] | None,
    code: str | None,
    payload: dict[str, Any] | None,
    tables: list[dict[str, Any]],
) -> None:
    """The task done with its outcome; the result rows kept for 24 hours; the flow behind it kept on the task's clock
    when a payload was built."""
    with get_db_context() as db:
        task = db.get(AssistantTask, task_id)
        if task is None:
            return
        now = _now()
        task.status, task.outcome, task.finished_at = "done", outcome, now
        task.state_json = json.dumps(state)
        if result is not None:
            task.result_json = json.dumps(result)
            task.result_expires_at = now + timedelta(hours=RESULT_HOURS)
        if payload is not None and code is not None:
            db.add(
                AssistantScratchFlow(
                    owner_id=task.owner_id,
                    task_id=task.id,
                    code=code,
                    payload_json=json.dumps(payload, default=str),
                    tables_json=json.dumps(tables),
                    expires_at=task.expires_at,
                )
            )
        db.commit()


def fail(task_id: int, error_code: str, message: str) -> None:
    with get_db_context() as db:
        db.query(AssistantTask).filter(AssistantTask.id == task_id).update(
            {
                AssistantTask.status: "failed",
                AssistantTask.error_code: error_code,
                AssistantTask.error_message: message,
                AssistantTask.finished_at: _now(),
            },
            synchronize_session=False,
        )
        db.commit()


def read(owner_id: int, task_uuid: str) -> dict[str, Any] | None:
    """The owner's task as the routes answer it, or ``None`` (another person's task reads as missing)."""
    with get_db_context() as db:
        task = (
            db.query(AssistantTask)
            .filter(AssistantTask.task_uuid == task_uuid, AssistantTask.owner_id == owner_id)
            .one_or_none()
        )
        if task is None:
            return None
        flow = (
            db.query(AssistantScratchFlow)
            .filter(AssistantScratchFlow.task_id == task.id)
            .order_by(AssistantScratchFlow.id.desc())
            .first()
        )
        request = json.loads(task.request_json or "{}")
        state = json.loads(task.state_json or "{}")
        live = task.result_json is not None and task.result_expires_at is not None and task.result_expires_at > _now()
        result = json.loads(task.result_json) if live else {}
        table = {k: result[k] for k in ("columns", "types", "rows", "truncated")} if "columns" in result else None
        return {
            "id": task.task_uuid,
            "kind": task.kind,
            "status": task.status,
            "outcome": task.outcome,
            "question": request.get("question"),
            "sentence": state.get("sentence"),
            "shape": state.get("shape"),
            "facts": state.get("facts") or [],
            "label": state.get("label"),
            "assumptions": state.get("assumptions") or [],
            "table": table,
            "code": flow.code if flow is not None else None,
            "tables": state.get("tables") or [],
            "sent": state.get("sent"),
            "reason": state.get("reason"),
            "message": state.get("message"),
            "next_step": state.get("next_step"),
            "model_said": state.get("model_said"),
            "detail": result.get("detail"),
            "provider": task.provider,
            "model": task.model,
            "usage": state.get("usage"),
            "error_code": task.error_code,
            "error_message": task.error_message,
        }
