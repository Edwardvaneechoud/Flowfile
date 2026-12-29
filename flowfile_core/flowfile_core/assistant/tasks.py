"""The assistant's task rows, written through the AI record (``ai/record.py``): written when a request arrives,
started, finished with the flow behind the answer, and read back by their owner only. The record's table holds every AI
place's rows; every reader here keeps to the assistant's own kinds (``contract.TASK_KINDS``), so another place's row
reads as missing and is not listed.

The result rows go into ``result_json`` with ``result_expires_at`` 24 hours ahead, in the same write; :func:`read`
checks that time itself, since the sweep may not have run yet; a profile's values go there too. A person's verdict is
kept in the record's verdict columns, and keeps the task and its flow a year. Every reader treats a task past its
``expires_at`` as gone, and :func:`read` and :func:`list_own` answer a task still queued or running past the longest
clock as failed (``interrupted``): the process running it stopped. A kind, an outcome, a reason or an error code the
contract does not list is refused with ``ValueError`` before anything is written. What was sent and the usage are the
record's one shape (:class:`record.Sent`, :class:`record.Usage`), written by :func:`record.finish`. :func:`read`
answers the record's part and passes the feature's own state keys through as they were kept.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy.orm import Session

from flowfile_core.ai import record
from flowfile_core.ai.place_record import Opened
from flowfile_core.assistant import contract, model
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import AssistantScratchFlow, AssistantTask

RESULT_HOURS = record.RESULT_HOURS
LISTED = record.LISTED
STOPPED_AFTER = timedelta(seconds=model.LOCAL_WALL_SECONDS + 60)
INTERRUPTED = record.INTERRUPTED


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
    return record.create(db, owner_id=owner_id, kind=kind, request=request, provider=provider, model=model)


def create_for(db: Session, *, owner_id: int, kind: str, request: dict[str, Any], provider: Any) -> AssistantTask:
    """A queued task naming the provider that will answer it and its model."""
    name, chosen = provider.name, getattr(provider, "model", None)
    return create(db, owner_id=owner_id, kind=kind, request=request, provider=name, model=chosen)


def opened(task: AssistantTask) -> Opened:
    """The task as its later writes name it: its id and its uuid."""
    return Opened(task.id, task.task_uuid)


def start(task: Opened) -> None:
    record.start(task.id, task.uuid)


def finish(
    task: Opened,
    *,
    outcome: str,
    state: dict[str, Any],
    result: dict[str, Any] | None,
    sent: record.Sent | None = None,
    usage: dict[str, int] | None = None,
    code: str | None = None,
    payload: dict[str, Any] | None = None,
    tables: Sequence[dict[str, Any]] = (),
) -> None:
    """The task done with its outcome and what was sent (nothing when ``sent`` is not given); the result rows kept for
    24 hours; the flow behind it kept on the task's clock when a payload was built; a staged change's ``diff_id`` kept
    on the record, so its accept or reject is noted."""
    _checked(outcome, contract.OUTCOMES, "outcome")
    _checked(state.get("reason"), contract.REASONS, "reason")
    flow = (code, payload, tables) if payload is not None and code is not None else None
    record.finish(
        task.id,
        task.uuid,
        outcome=outcome,
        state=state,
        sent=sent or record.Sent(),
        usage=record.Usage(usage),
        result=result,
        diff_id=state.get("diff_id"),
        flow=flow,
    )


def fail(task: Opened, error_code: str, message: str) -> None:
    _checked(error_code, contract.ERROR_CODES, "error code")
    record.fail(task.id, task.uuid, error_code, message)


def _own(db: Session, owner_id: int, task_uuid: str) -> AssistantTask | None:
    """The owner's row of one of the assistant's own kinds; another AI place's row reads as missing."""
    row = record.own_row(db, owner_id, task_uuid)
    return row if row is not None and row.kind in contract.TASK_KINDS else None


def _status(task: AssistantTask) -> tuple[str, str | None, str | None]:
    """The task's status, error code and message as they are read: still queued or running past the longest clock
    means the process running it stopped."""
    return record.status_of(task, STOPPED_AFTER)


def _scratch(db: Session, task_id: int) -> AssistantScratchFlow | None:
    unexpired = AssistantScratchFlow.expires_at.is_(None) | (AssistantScratchFlow.expires_at > _now())
    return (
        db.query(AssistantScratchFlow)
        .filter(AssistantScratchFlow.task_id == task_id, unexpired)
        .order_by(AssistantScratchFlow.id.desc())
        .first()
    )


@dataclass(frozen=True)
class TaskFlow:
    """The flow behind an owner's answer: the task's row id and status, the code, its built payload and its sources;
    for an answer from an approved metric, the metric's query (``namespace_id`` and ``query``); the question asked."""

    task_id: int
    status: str
    code: str | None
    payload: dict[str, Any] | None
    tables: list[dict[str, Any]]
    metric_query: dict[str, Any] | None = None
    question: str | None = None
    outcome: str | None = None
    added: list[int] = field(default_factory=list)
    task_uuid: str = ""

    @property
    def task(self) -> Opened:
        return Opened(self.task_id, self.task_uuid)


def mark_added(owner_id: int, task_uuid: str, ids: list[int]) -> None:
    with get_db_context() as db:
        task = _own(db, owner_id, task_uuid)
        if task is not None:
            task.state_json = json.dumps({**json.loads(task.state_json or "{}"), "added_node_ids": ids})
            db.commit()


def flow_of(owner_id: int, task_uuid: str) -> TaskFlow | None:
    """The owner's task with the newest flow kept for it, or ``None`` (another person's task reads as missing)."""
    with get_db_context() as db:
        task = _own(db, owner_id, task_uuid)
        if task is None:
            return None
        question = json.loads(task.request_json or "{}").get("question")
        flow = _scratch(db, task.id)
        if flow is None:
            return TaskFlow(task.id, task.status, None, None, [], question=question, task_uuid=task.task_uuid)
        payload = json.loads(flow.payload_json) if flow.payload_json else None
        state = json.loads(task.state_json or "{}")
        tables = json.loads(flow.tables_json or "[]")
        return TaskFlow(
            task.id,
            task.status,
            flow.code,
            payload,
            tables,
            state.get("metric_query"),
            question,
            task.outcome,
            state.get("added_node_ids", []),
            task.task_uuid,
        )


@dataclass(frozen=True)
class Followed:
    """What a follow-up may take from the earlier task: never its result. ``picked``: the tables the assistant chose
    for it."""

    task_uuid: str
    kind: str
    status: str
    question: str | None
    assumptions: list[str]
    code: str | None
    tables: list[dict[str, Any]]
    picked: list[dict[str, Any]] = field(default_factory=list)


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
            # a metric answer's code is its SQL, no lines for a follow-up to change
            code=flow.code if flow is not None and not state.get("metric_query") else None,
            tables=json.loads(flow.tables_json or "[]")
            if flow is not None
            else [t for t in state.get("tables") or [] if "flow_id" in t],
            picked=list(state.get("picked") or []),
        )


def keep_rerun(
    task: Opened,
    *,
    outcome: str,
    state: dict[str, Any],
    result: dict[str, Any] | None,
    notes: Sequence[dict[str, str]] = (),
    replaces: frozenset[str] = frozenset({"empty"}),
    flow: tuple[str, dict[str, Any]] | None = None,
) -> None:
    """A rerun's sentence and rows written over the task's, the rows kept for 24 hours from now. A verdict stays, and
    the state says it was given before this run (``judged_before_rerun``). The notes of the kinds this run counts
    again (``replaces``) are this run's (``notes``): those an earlier run wrote are replaced, the other notes stay.
    ``flow`` (code, built payload), when this run ran other code than the first, is written over the kept flow's."""
    _checked(outcome, contract.OUTCOMES, "outcome")
    _checked(state.get("reason"), contract.REASONS, "reason")
    with get_db_context() as db:
        row = db.query(AssistantTask).filter_by(id=task.id, task_uuid=task.uuid).one_or_none()
        if row is None:
            return
        kept = json.loads(row.state_json or "{}")
        kept.update(state)
        if notes or "notes" in kept:
            kept["notes"] = [*notes, *(n for n in kept.get("notes") or [] if n.get("kind") not in replaces)]
        if row.verdict is not None:
            kept["judged_before_rerun"] = True
        row.outcome, row.state_json = outcome, json.dumps(kept)
        row.result_json = json.dumps(result) if result is not None else None
        row.result_expires_at = _now() + timedelta(hours=RESULT_HOURS) if result is not None else None
        scratch = _scratch(db, row.id) if flow is not None else None
        if scratch is not None:
            scratch.code, scratch.payload_json = flow[0], json.dumps(flow[1], default=str)
        db.commit()


def set_verdict(owner_id: int, task_uuid: str, verdict: str | None, note: str | None) -> bool | None:
    """Keep the owner's verdict on a finished task: ``None`` when there is no such task (another AI place's row
    included), ``False`` when it is not finished yet."""
    with get_db_context() as db:
        if _own(db, owner_id, task_uuid) is None:
            return None
    return record.set_verdict(owner_id, task_uuid, verdict, note)


def _line(task: AssistantTask) -> dict[str, Any]:
    state = json.loads(task.state_json or "{}")
    return {
        "id": task.task_uuid,
        "kind": task.kind,
        "status": _status(task)[0],
        "outcome": task.outcome,
        "question": json.loads(task.request_json or "{}").get("question"),
        "sentence": state.get("sentence"),
        "message": state.get("message"),
        "verdict": record.verdict_of(task),
        "created_at": task.created_at.isoformat() if task.created_at else None,
    }


def list_own(owner_id: int, limit: int = LISTED) -> list[dict[str, Any]]:
    """The owner's tasks of the assistant's own kinds, newest first, as one line each, through the record's one
    listing (:func:`record.listed`); other AI places' rows are not listed."""
    return record.listed(owner_id, contract.TASK_KINDS, limit=limit, shape=_line)[0]


LISTS = ("facts", "assumptions", "tables", "uses", "questions", "flags", "not_translated", "options")
"""The state keys a task reads as a list, empty when its feature kept none."""


def read(owner_id: int, task_uuid: str) -> dict[str, Any] | None:
    """The owner's task as the routes answer it, or ``None`` (another person's task reads as missing): every key its
    feature kept in its state, then the record's own part, which wins."""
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
        if table is not None:
            table["total_rows"] = result.get("total_rows")
        status, error_code, error_message = _status(task)
        return {
            **state,
            **{key: state.get(key) or [] for key in LISTS},
            "id": task.task_uuid,
            "kind": task.kind,
            "status": status,
            "outcome": task.outcome,
            "question": request.get("question"),
            "table": table,
            "code": flow.code if flow is not None else None,
            "metric": state.get("metric"),
            "detail": result.get("detail"),
            "profile": result.get("profile"),
            "provider": task.provider,
            "model": task.model,
            "error_code": error_code,
            "error_message": error_message,
            "verdict": record.verdict_of(task),
            "created_at": task.created_at.isoformat() if task.created_at else None,
        }
