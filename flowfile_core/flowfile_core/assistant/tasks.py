"""The assistant's task rows: written when a request arrives, started, finished with the flow behind the answer, and
read back by their owner only.

The result rows go into ``result_json`` with ``result_expires_at`` 24 hours ahead, in the same write; :func:`read`
checks that time itself, since the sweep runs only at startup; a profile's values go there too. A person's verdict is
kept in ``state_json``. Every reader treats a task past its ``expires_at`` as gone, and :func:`read` and
:func:`list_own` answer a task still queued or running past the longest clock as failed (``interrupted``): the
process running it stopped. A kind, an outcome, a reason or an error code the contract does not list is refused with
``ValueError`` before anything is written.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy.orm import Session

from flowfile_core.assistant import contract, model
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import AssistantScratchFlow, AssistantTask

RESULT_HOURS = 24
LISTED = 50
STOPPED_AFTER = timedelta(seconds=model.LOCAL_WALL_SECONDS + 60)
INTERRUPTED = "Flowfile stopped before this finished. Ask again."


def _now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def _checked(value: str | None, allowed: frozenset[str], what: str) -> None:
    if value is not None and value not in allowed:
        raise ValueError(f"{what} {value!r} is not one of {sorted(allowed)}")


def reason_fields(reasons: dict[str, tuple[str, str]], reason: str | None) -> dict[str, str | None]:
    """The reason with its message and next step, as the person reads them, for a task's state."""
    message, next_step = reasons.get(reason or "", (None, None))
    return {"reason": reason, "message": message, "next_step": next_step}


def create(
    db: Session, *, owner_id: int, kind: str, request: dict[str, Any], provider: str | None, model: str | None
) -> AssistantTask:
    """A queued task from the app, written on the caller's session and committed."""
    _checked(kind, contract.TASK_KINDS, "kind")
    task = AssistantTask(
        kind=kind,
        status="queued",
        owner_id=owner_id,
        source="app",
        request_json=json.dumps(request),
        provider=provider,
        model=model,
        created_at=_now(),
    )
    db.add(task)
    db.commit()
    db.refresh(task)
    return task


def create_for(db: Session, *, owner_id: int, kind: str, request: dict[str, Any], provider: Any) -> AssistantTask:
    """A queued task naming the provider that will answer it and its model."""
    name, chosen = provider.name, getattr(provider, "model", None)
    return create(db, owner_id=owner_id, kind=kind, request=request, provider=name, model=chosen)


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
    code: str | None = None,
    payload: dict[str, Any] | None = None,
    tables: Sequence[dict[str, Any]] = (),
) -> None:
    """The task done with its outcome; the result rows kept for 24 hours; the flow behind it kept on the task's clock
    when a payload was built."""
    _checked(outcome, contract.OUTCOMES, "outcome")
    _checked(state.get("reason"), contract.REASONS, "reason")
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
                    tables_json=json.dumps(list(tables)),
                    expires_at=task.expires_at,
                )
            )
        db.commit()


def fail(task_id: int, error_code: str, message: str) -> None:
    _checked(error_code, contract.ERROR_CODES, "error code")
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


def _own(db: Session, owner_id: int, task_uuid: str) -> AssistantTask | None:
    return (
        db.query(AssistantTask)
        .filter(
            AssistantTask.task_uuid == task_uuid,
            AssistantTask.owner_id == owner_id,
            AssistantTask.expires_at > _now(),
        )
        .one_or_none()
    )


def _status(task: AssistantTask) -> tuple[str, str | None, str | None]:
    """The task's status, error code and message as they are read: still queued or running past the longest clock
    means the process running it stopped."""
    if task.status in ("queued", "running") and task.created_at is not None:
        if task.created_at < _now() - STOPPED_AFTER:
            return "failed", "interrupted", INTERRUPTED
    return task.status, task.error_code, task.error_message


def _scratch(db: Session, task_id: int) -> AssistantScratchFlow | None:
    return (
        db.query(AssistantScratchFlow)
        .filter(AssistantScratchFlow.task_id == task_id)
        .order_by(AssistantScratchFlow.id.desc())
        .first()
    )


@dataclass(frozen=True)
class TaskFlow:
    """The flow behind an owner's answer: the task's row id and status, the code, its built payload and its sources."""

    task_id: int
    status: str
    code: str | None
    payload: dict[str, Any] | None
    tables: list[dict[str, Any]]


def flow_of(owner_id: int, task_uuid: str) -> TaskFlow | None:
    """The owner's task with the newest flow kept for it, or ``None`` (another person's task reads as missing)."""
    with get_db_context() as db:
        task = _own(db, owner_id, task_uuid)
        if task is None:
            return None
        flow = _scratch(db, task.id)
        if flow is None:
            return TaskFlow(task.id, task.status, None, None, [])
        payload = json.loads(flow.payload_json) if flow.payload_json else None
        return TaskFlow(task.id, task.status, flow.code, payload, json.loads(flow.tables_json or "[]"))


@dataclass(frozen=True)
class Followed:
    """What a follow-up may take from the earlier task: never its result."""

    task_uuid: str
    kind: str
    status: str
    question: str | None
    assumptions: list[str]
    code: str | None
    tables: list[dict[str, Any]]


def followed(owner_id: int, task_uuid: str) -> Followed | None:
    """The owner's earlier task as a follow-up reads it, or ``None`` (another person's task reads as missing)."""
    with get_db_context() as db:
        task = _own(db, owner_id, task_uuid)
        if task is None:
            return None
        flow = _scratch(db, task.id)
        state = json.loads(task.state_json or "{}")
        return Followed(
            task_uuid=task.task_uuid,
            kind=task.kind,
            status=task.status,
            question=json.loads(task.request_json or "{}").get("question"),
            assumptions=[a["text"] for a in state.get("assumptions") or [] if a.get("text")],
            code=flow.code if flow is not None else None,
            tables=json.loads(flow.tables_json or "[]") if flow is not None else [],
        )


def keep_rerun(task_id: int, *, outcome: str, state: dict[str, Any], result: dict[str, Any] | None) -> None:
    """A rerun's sentence and rows written over the task's, the rows kept for 24 hours from now."""
    _checked(outcome, contract.OUTCOMES, "outcome")
    _checked(state.get("reason"), contract.REASONS, "reason")
    with get_db_context() as db:
        task = db.get(AssistantTask, task_id)
        if task is None:
            return
        kept = json.loads(task.state_json or "{}")
        kept.update(state)
        task.outcome, task.state_json = outcome, json.dumps(kept)
        task.result_json = json.dumps(result) if result is not None else None
        task.result_expires_at = _now() + timedelta(hours=RESULT_HOURS) if result is not None else None
        db.commit()


def set_verdict(owner_id: int, task_uuid: str, verdict: str, note: str | None) -> bool | None:
    """Keep the owner's verdict on a finished task: ``None`` when there is no such task, ``False`` when it is not
    finished yet."""
    with get_db_context() as db:
        task = _own(db, owner_id, task_uuid)
        if task is None:
            return None
        if task.status != "done":
            return False
        state = json.loads(task.state_json or "{}")
        state["verdict"] = {"verdict": verdict, "note": note or None, "at": _now().isoformat()}
        task.state_json = json.dumps(state)
        db.commit()
        return True


def list_own(owner_id: int, limit: int = LISTED) -> list[dict[str, Any]]:
    """The owner's tasks, newest first, as one line each."""
    with get_db_context() as db:
        rows = (
            db.query(AssistantTask)
            .filter(AssistantTask.owner_id == owner_id, AssistantTask.expires_at > _now())
            .order_by(AssistantTask.created_at.desc(), AssistantTask.id.desc())
            .limit(limit)
            .all()
        )
        out = []
        for task in rows:
            state = json.loads(task.state_json or "{}")
            out.append(
                {
                    "id": task.task_uuid,
                    "kind": task.kind,
                    "status": _status(task)[0],
                    "outcome": task.outcome,
                    "question": json.loads(task.request_json or "{}").get("question"),
                    "sentence": state.get("sentence"),
                    "message": state.get("message"),
                    "verdict": state.get("verdict"),
                    "created_at": task.created_at.isoformat() if task.created_at else None,
                }
            )
        return out


def read(owner_id: int, task_uuid: str) -> dict[str, Any] | None:
    """The owner's task as the routes answer it, or ``None`` (another person's task reads as missing)."""
    with get_db_context() as db:
        task = _own(db, owner_id, task_uuid)
        if task is None:
            return None
        flow = _scratch(db, task.id)
        request = json.loads(task.request_json or "{}")
        state = json.loads(task.state_json or "{}")
        live = task.result_json is not None and task.result_expires_at is not None and task.result_expires_at > _now()
        result = json.loads(task.result_json) if live else {}
        table = {k: result[k] for k in ("columns", "types", "rows", "truncated")} if "columns" in result else None
        status, error_code, error_message = _status(task)
        return {
            "id": task.task_uuid,
            "kind": task.kind,
            "status": status,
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
            "error_code": error_code,
            "error_message": error_message,
            "verdict": state.get("verdict"),
            "follows": state.get("follows"),
            "changed": state.get("changed"),
            "created_at": task.created_at.isoformat() if task.created_at else None,
            "profile": result.get("profile"),
            "summary": state.get("summary"),
            "questions": state.get("questions") or [],
            "flags": state.get("flags") or [],
            "not_translated": state.get("not_translated") or [],
        }
