"""The record every AI place writes: one row per request, in the table ``assistant_tasks``.

A row says who asked, where (``kind``), which provider and model answered, what was sent (:class:`Sent`), the usage
(:class:`Usage`), the outcome and the person's verdict. :func:`create` and :func:`finish` refuse a kind or an outcome
the sets below do not list before anything is written; both are plain strings, never a database enum.

A row expires ``ASSISTANT_CONTENT_DAYS`` after it was written and its result rows after :data:`RESULT_HOURS`. A verdict
is kept on any row; on a row of one of :data:`VERDICT_KEEPS`, the assistant's own kinds, whose verdicts are read back,
it also keeps the row :data:`KEPT_DAYS` after the verdict, with the flow behind it. A verdict taken back puts the
expiry back to what an unjudged row has. Its owner may delete a row with its flow (:func:`forget`). A row is
its owner's in every mode: no reader answers another person's. Every reader treats a row past ``expires_at`` as gone;
:func:`sweep` deletes those at startup and, at most once an hour, when a row is created. At startup
:func:`close_interrupted` closes the rows a stopped process left queued or running, once they are older than every
clock (:data:`STALE_AFTER`), so a second core on the same database leaves the first one's requests alone.
:func:`listed` is the one way of listing an owner's rows, each as :func:`line_of` reads it unless the caller shapes
it; :func:`read` answers one row.

``ai`` never imports ``assistant``; the assistant's ``tasks`` module writes through this one.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import case, func, or_, select
from sqlalchemy.orm import Session

from flowfile_core.ai.providers.local import is_on_device
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import ASSISTANT_CONTENT_DAYS, AssistantScratchFlow, AssistantTask

logger = logging.getLogger(__name__)

KINDS: frozenset[str] = frozenset(
    {
        "ask", "profile", "fix_run", "paste_flow", "chat", "explain", "docgen", "lineage", "agent", "simple_build",
        "palette", "ghost", "cron", "node_code", "join_keys", "chart", "dashboard_plan", "dashboard_story",
        "semantic_draft", "semantic_suggest", "semantic_ask", "intent", "fact_draft", "node_design",
        "flow_description",
    }
)  # fmt: skip
"""The AI places that write a record."""

OUTCOMES: frozenset[str] = frozenset({"answered", "abstain", "explanation", "proposed", "failed", "answer", "refused"})
"""How a request ended. ``answer`` and ``refused`` are the assistant's words from before this set."""

VERDICTS = ("right", "not_right")
VERDICT_KEEPS: frozenset[str] = frozenset({"ask", "profile", "fix_run", "paste_flow"})
"""The assistant's own kinds (its contract's task kinds): a verdict on one keeps the row and its flow a year."""
CHANGE_ACTIONS = ("accepted", "rejected")
ANSWER_KINDS: frozenset[str] = frozenset({"ask", "profile"})
"""The kinds whose line carries the answer's sentence, or the message of one with no answer."""
STAGING_KINDS: frozenset[str] = frozenset({"agent", "simple_build", "paste_flow"})
"""The kinds whose line says how many operations they staged."""
RESULT_HOURS = 24
KEPT_DAYS = 365
SWEEP_EVERY_SECONDS = 3600
LISTED = 50
INTERRUPTED = "Flowfile stopped before this finished. Ask again."
STALE_AFTER = timedelta(minutes=10)
"""Longer than any AI request runs, so a row queued or running this long was left by a process that stopped."""
AGENT_STALE_AFTER = timedelta(hours=1)
"""An agent run's clock: one run makes many model calls, each up to five minutes on the on-device model."""


def _stale_after(kind: str | None, after: timedelta) -> timedelta:
    return max(after, AGENT_STALE_AFTER) if kind == "agent" else after


@dataclass
class Sent:
    """What was sent to the model, in one shape for every place.

    ``level``: ``nothing`` (only the person's own words), ``structure`` (names, types, flow shape, settings without
    data values) or ``values`` (sample rows, statistics, or settings that carry data). ``sources``: one entry per
    table, file, flow, node or other page item (``name``, ``kind``, ``columns``, ``rows_sampled``,
    ``columns_kept_back``), with, when they hold: ``open`` (the flow open in the Designer), ``chosen`` (a table the
    assistant chose), ``offered`` (on the assistant's menu of tables), ``near`` (on that menu from where it looked
    first), ``row_count`` (the item's row count went), ``used`` (the columns an answer used, read from its code) and
    ``error`` (a failed step's error text went whole, :func:`~flowfile_core.ai.data_rule.error_for_model`).
    ``facts``: the semantic facts used, empty when none. ``calls``: one word per model call. ``on_device``: values went
    to the on-device model, so they never left this computer. ``turns``: earlier turns of the conversation sent.
    ``left_out``: page items left out as not found or not the person's. ``looked_first``: where the assistant looked
    first for tables (``{kind, name}``), when a table from there made its menu. The last three are left out of
    :meth:`as_dict` while empty, so a record written before them reads the same.
    """

    level: str = "nothing"
    sources: list[dict[str, Any]] = field(default_factory=list)
    facts: dict[str, Any] = field(default_factory=dict)
    calls: list[str] = field(default_factory=list)
    on_device: bool = False
    turns: int = 0
    left_out: int = 0
    looked_first: dict[str, Any] | None = None

    def for_provider(self, provider: Any) -> Sent:
        """This record, with ``on_device`` set when values went to ``provider`` (a name or a provider) and it is the
        on-device model."""
        self.on_device = self.level == "values" and is_on_device(provider)
        return self

    def as_dict(self) -> dict[str, Any]:
        out = asdict(self)
        for key in ("turns", "left_out", "looked_first"):
            if not out[key]:
                del out[key]
        return out


class Usage(dict):
    """A request's model calls and tokens: always ``calls``, ``prompt_tokens``, ``completion_tokens``,
    ``total_tokens`` and ``cached_tokens`` (the prompt tokens read from the provider's cache), each starting at 0."""

    KEYS = ("calls", "prompt_tokens", "completion_tokens", "total_tokens", "cached_tokens")

    def __init__(self, counts: Mapping[str, int] | None = None, **more: int) -> None:
        given = {**(counts or {}), **more}
        super().__init__({key: int(given.get(key, 0) or 0) for key in self.KEYS})

    def as_dict(self) -> dict[str, int]:
        return {key: int(self.get(key, 0)) for key in self.KEYS}


_sweep_lock = threading.Lock()
_last_sweep: float | None = None


def _now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def _checked(value: str | None, allowed: Sequence[str], what: str) -> None:
    if value is not None and value not in allowed:
        raise ValueError(f"{what} {value!r} is not one of {sorted(allowed)}")


def create(
    db: Session,
    *,
    owner_id: int,
    kind: str,
    request: dict[str, Any],
    provider: str | None,
    model: str | None,
    flow_id: int | None = None,
) -> AssistantTask:
    """A queued record, written on the caller's session and committed; sweeps expired rows when an hour has passed."""
    _checked(kind, KINDS, "kind")
    row = AssistantTask(
        kind=kind,
        status="queued",
        owner_id=owner_id,
        source="app",
        request_json=json.dumps(request),
        provider=provider,
        model=model,
        flow_id=flow_id,
        created_at=_now(),
    )
    db.add(row)
    db.commit()
    db.refresh(row)
    if _sweep_due():
        try:
            sweep()
        except Exception:  # noqa: BLE001
            logger.exception("AI record sweep failed")
    return row


def _this(record_id: int, record_uuid: str) -> Any:
    """The filter for one record: its id and its uuid, since a forgotten row's id may be another row's now."""
    return (AssistantTask.id == record_id) & (AssistantTask.task_uuid == record_uuid)


def start(record_id: int, record_uuid: str) -> None:
    with get_db_context() as db:
        db.query(AssistantTask).filter(_this(record_id, record_uuid)).update(
            {AssistantTask.status: "running", AssistantTask.started_at: _now()}, synchronize_session=False
        )
        db.commit()


def finish(
    record_id: int,
    record_uuid: str,
    *,
    outcome: str,
    state: dict[str, Any],
    sent: Sent,
    usage: Usage,
    result: dict[str, Any] | None = None,
    diff_id: str | None = None,
    flow: tuple[str, dict[str, Any], Sequence[dict[str, Any]]] | None = None,
) -> None:
    """The record done with its outcome; ``sent`` and ``usage`` are kept in its state, the result rows for 24 hours,
    and ``flow`` (code, built payload, sources), the flow behind an answer, on the record's clock."""
    full = {**state, "sent": sent.as_dict(), "usage": Usage(usage).as_dict()}
    finish_state(record_id, record_uuid, outcome=outcome, state=full, result=result, diff_id=diff_id, flow=flow)


def finish_state(
    record_id: int,
    record_uuid: str,
    *,
    outcome: str,
    state: dict[str, Any],
    result: dict[str, Any] | None = None,
    diff_id: str | None = None,
    flow: tuple[str, dict[str, Any], Sequence[dict[str, Any]]] | None = None,
) -> None:
    """The record done, its ``state`` written as given (:func:`finish` adds what was sent and the usage). ``flow``
    (code, built payload, sources) is the flow behind an answer, kept on the record's clock and in the same write."""
    _checked(outcome, OUTCOMES, "outcome")
    with get_db_context() as db:
        row = db.query(AssistantTask).filter(_this(record_id, record_uuid)).one_or_none()
        if row is None:
            return
        sent = state.get("sent")
        if isinstance(sent, dict):
            on_device = sent.get("level") == "values" and is_on_device(row.provider)
            state = {**state, "sent": {**sent, "on_device": on_device}}
        now = _now()
        row.status, row.outcome, row.finished_at = "done", outcome, now
        row.state_json = json.dumps(state)
        row.diff_id = diff_id
        if result is not None:
            row.result_json = json.dumps(result)
            row.result_expires_at = now + timedelta(hours=RESULT_HOURS)
        if flow is not None:
            code, payload, tables = flow
            db.add(
                AssistantScratchFlow(
                    owner_id=row.owner_id,
                    task_id=row.id,
                    code=code,
                    payload_json=json.dumps(payload, default=str),
                    tables_json=json.dumps(list(tables)),
                    expires_at=row.expires_at,
                )
            )
        db.commit()


def fail(record_id: int, record_uuid: str, error_code: str, message: str) -> None:
    with get_db_context() as db:
        db.query(AssistantTask).filter(_this(record_id, record_uuid)).update(
            {
                AssistantTask.status: "failed",
                AssistantTask.error_code: error_code,
                AssistantTask.error_message: message,
                AssistantTask.finished_at: _now(),
            },
            synchronize_session=False,
        )
        db.commit()


def own_row(db: Session, owner_id: int, record_uuid: str) -> AssistantTask | None:
    """The owner's unexpired row; another person's reads as missing."""
    return (
        db.query(AssistantTask)
        .filter(
            AssistantTask.task_uuid == record_uuid,
            AssistantTask.owner_id == owner_id,
            AssistantTask.expires_at > _now(),
        )
        .one_or_none()
    )


def verdict_of(row: AssistantTask) -> dict[str, Any] | None:
    """The row's verdict as the routes answer it, or ``None``."""
    if row.verdict is None:
        return None
    at = row.verdict_at.isoformat() if row.verdict_at else None
    return {"verdict": row.verdict, "note": row.verdict_note, "at": at}


def set_verdict(owner_id: int, record_uuid: str, verdict: str | None, note: str | None) -> bool | None:
    """Keep the owner's verdict on a finished row, or take it back with ``None``. On a row of :data:`VERDICT_KEEPS`
    the row and the flow behind it are then kept 365 days from now; on any other row the expiry is left alone. Taken
    back, the row and its flow expire when an unjudged row would. Either way the row no longer holds a verdict given
    before a rerun (``judged_before_rerun``). ``None`` when there is no such row, ``False`` when it is not finished."""
    _checked(verdict, VERDICTS, "verdict")
    with get_db_context() as db:
        row = own_row(db, owner_id, record_uuid)
        if row is None:
            return None
        if row.status != "done":
            return False
        now = _now()
        if verdict is None:
            row.verdict, row.verdict_note, row.verdict_at = None, None, None
        else:
            row.verdict, row.verdict_note, row.verdict_at = verdict, note or None, now
        state = json.loads(row.state_json or "{}")
        if state.pop("judged_before_rerun", None) is not None:
            row.state_json = json.dumps(state)
        flows = db.query(AssistantScratchFlow).filter(AssistantScratchFlow.task_id == row.id).all()
        if verdict is None:
            row.expires_at = row.created_at + timedelta(days=ASSISTANT_CONTENT_DAYS)
            for flow in flows:
                flow.kept_by, flow.expires_at = None, row.expires_at
        elif row.kind in VERDICT_KEEPS:
            row.expires_at = now + timedelta(days=KEPT_DAYS)
            for flow in flows:
                flow.kept_by, flow.expires_at = "verdict", row.expires_at
        db.commit()
        return True


def forget(owner_id: int, record_uuid: str) -> bool:
    """Delete the owner's row and the flows kept with it; ``False`` when they have no such row."""
    with get_db_context() as db:
        row = (
            db.query(AssistantTask)
            .filter(AssistantTask.task_uuid == record_uuid, AssistantTask.owner_id == owner_id)
            .one_or_none()
        )
        if row is None:
            return False
        db.query(AssistantScratchFlow).filter(AssistantScratchFlow.task_id == row.id).delete(synchronize_session=False)
        db.delete(row)
        db.commit()
        return True


def note_change(diff_id: str, action: str) -> None:
    """Note that the staged change ``diff_id`` was accepted or rejected, on the row that holds it; a diff no row holds
    is fine. A failed write is logged, never raised: the change itself already happened."""
    _checked(action, CHANGE_ACTIONS, "action")
    try:
        with get_db_context() as db:
            row = (
                db.query(AssistantTask)
                .filter(AssistantTask.diff_id == diff_id, AssistantTask.expires_at > _now())
                .order_by(AssistantTask.id.desc())
                .first()
            )
            if row is None:
                return
            state = json.loads(row.state_json or "{}")
            state["change"] = {"action": action, "at": _now().isoformat()}
            row.state_json = json.dumps(state)
            db.commit()
    except Exception:  # noqa: BLE001
        logger.exception("Could not note the %s change on its AI record", action)


def status_of(row: AssistantTask, after: timedelta = STALE_AFTER) -> tuple[str, str | None, str | None]:
    """The row's status, error code and message as they are read: queued or running for longer than ``after`` means
    the process running it stopped."""
    since = (row.started_at if row.status == "running" else None) or row.created_at
    if row.status in ("queued", "running") and since is not None and since < _now() - _stale_after(row.kind, after):
        return "failed", "interrupted", INTERRUPTED
    return row.status, row.error_code, row.error_message


def _loaded(text: str | None) -> dict[str, Any]:
    value = json.loads(text or "{}")
    return value if isinstance(value, dict) else {}


def _question(request: Mapping[str, Any]) -> str | None:
    """The person's words as their place kept them: an answer's, a profile's, a paste's or a fix's ``question`` (an
    agent run's own words since it keeps them), Simple build's ``user_request``, else an agent run's ``prompt``."""
    for key in ("question", "user_request", "prompt"):
        value = request.get(key)
        if isinstance(value, str) and value.strip():
            return value
    return None


def line_of(row: AssistantTask) -> dict[str, Any]:
    """The row as a list shows it, each part read from where its place keeps it; a row written before a part was kept
    reads ``None`` there. ``op_count`` is 0 for a staging kind that staged nothing (a paste keeps it as ``nodes``),
    ``None`` for the other kinds."""
    request, state = _loaded(row.request_json), _loaded(row.state_json)
    answer = row.kind in ANSWER_KINDS
    op_count = int(state.get("op_count") or state.get("nodes") or 0) if row.kind in STAGING_KINDS else None
    return {
        "id": row.task_uuid,
        "kind": row.kind,
        "status": status_of(row)[0],
        "outcome": row.outcome,
        "question": _question(request),
        "sentence": state.get("sentence") if answer else None,
        "message": state.get("message") if answer else None,
        "flow_id": row.flow_id if row.flow_id is not None else state.get("flow_id"),
        "flow_name": state.get("flow_name") or request.get("flow_name"),
        "op_count": op_count,
        "steps": state.get("steps"),
        "change": state.get("change"),
        "verdict": verdict_of(row),
        "provider": row.provider,
        "model": row.model,
        "created_at": row.created_at.isoformat() if row.created_at else None,
    }


def listed(
    owner_id: int,
    kinds: Collection[str],
    *,
    limit: int = LISTED,
    before: str | None = None,
    shape: Callable[[AssistantTask], dict[str, Any]] = line_of,
) -> tuple[list[dict[str, Any]], bool]:
    """The owner's unexpired rows of ``kinds``, newest first, at most ``limit``, each as ``shape`` reads it, and whether
    older ones exist. With ``before`` (a row's uuid) only the rows older than that row; a row that is not the owner's
    lists nothing. Every list of records reads through here."""
    with get_db_context() as db:
        query = db.query(AssistantTask).filter(
            AssistantTask.owner_id == owner_id,
            AssistantTask.kind.in_(list(kinds)),
            AssistantTask.expires_at > _now(),
        )
        if before is not None:
            anchor = own_row(db, owner_id, before)
            if anchor is None:
                return [], False
            same_time_older = (AssistantTask.created_at == anchor.created_at) & (AssistantTask.id < anchor.id)
            query = query.filter((AssistantTask.created_at < anchor.created_at) | same_time_older)
        rows = query.order_by(AssistantTask.created_at.desc(), AssistantTask.id.desc()).limit(limit + 1).all()
        return [shape(row) for row in rows[:limit]], len(rows) > limit


def read(owner_id: int, record_uuid: str) -> dict[str, Any] | None:
    """The owner's row as they read it: its line, the request, what was sent, the usage, the staged change and how it
    ended. ``None`` for another person's."""
    with get_db_context() as db:
        row = own_row(db, owner_id, record_uuid)
        if row is None:
            return None
        state = _loaded(row.state_json)
        _, error_code, error_message = status_of(row)
        return {
            **line_of(row),
            "request": _loaded(row.request_json),
            "sent": state.get("sent"),
            "usage": state.get("usage"),
            "diff_id": row.diff_id,
            "error_code": error_code,
            "error_message": error_message,
            "finished_at": row.finished_at.isoformat() if row.finished_at else None,
        }


def activity_line(row: AssistantTask, username: str | None) -> dict[str, Any]:
    """One request as an administrator reads it: who, when, where, which model, how it ended, the tokens, the level
    sent and each source by name with how much of it went. Never the person's words, an answer or a row."""
    state = _loaded(row.state_json)
    sent, usage = state.get("sent") or {}, state.get("usage") or {}
    return {
        "id": row.task_uuid,
        "at": row.created_at.isoformat() if row.created_at else None,
        "user_id": row.owner_id,
        "username": username,
        "kind": row.kind,
        "provider": row.provider,
        "model": row.model,
        "status": status_of(row)[0],
        "outcome": row.outcome,
        "level": sent.get("level"),
        "on_device": bool(sent.get("on_device")),
        "total_tokens": int(usage.get("total_tokens") or 0),
        "calls": int(usage.get("calls") or 0),
        "sources": [
            {
                "name": source.get("name"),
                "kind": source.get("kind"),
                "columns": source.get("columns"),
                "rows_sampled": source.get("rows_sampled"),
                "columns_kept_back": source.get("columns_kept_back"),
            }
            for source in sent.get("sources") or []
            if isinstance(source, dict)
        ],
    }


_ACTIVITY_COLUMNS = (
    AssistantTask.id,
    AssistantTask.task_uuid,
    AssistantTask.kind,
    AssistantTask.status,
    AssistantTask.outcome,
    AssistantTask.owner_id,
    AssistantTask.provider,
    AssistantTask.model,
    AssistantTask.state_json,
    AssistantTask.error_code,
    AssistantTask.error_message,
    AssistantTask.created_at,
    AssistantTask.started_at,
)
"""The columns :func:`activity_line` reads: never the request, a result or a case, which can be large."""


@dataclass
class Activity:
    """A page of what AI read: its lines, whether older ones exist and how many requests are listed in all."""

    lines: list[dict[str, Any]]
    more: bool
    total: int


def activity(limit: int = LISTED, before: str | None = None) -> Activity:
    """Every person's unexpired requests, newest first, at most ``limit``, each as :func:`activity_line` reads it,
    whether older ones exist and how many there are; with ``before`` (a row's uuid) only the rows older than that row.
    Keyset on the primary key, so every page costs the same. For an administrator's read of a server; the caller
    checks who asks."""
    from sqlalchemy.orm import load_only

    from flowfile_core.database.models import User

    with get_db_context() as db:
        live = AssistantTask.expires_at > _now()
        total = db.query(func.count(AssistantTask.id)).filter(live).scalar() or 0
        query = (
            db.query(AssistantTask, User.username)
            .options(load_only(*_ACTIVITY_COLUMNS))
            .outerjoin(User, User.id == AssistantTask.owner_id)
            .filter(live)
        )
        if before is not None:
            edge = db.query(AssistantTask.id).filter(AssistantTask.task_uuid == before).scalar()
            if edge is None:
                return Activity([], False, total)
            query = query.filter(AssistantTask.id < edge)
        rows = query.order_by(AssistantTask.id.desc()).limit(limit + 1).all()
        return Activity([activity_line(row, username) for row, username in rows[:limit]], len(rows) > limit, total)


def _sweep_due() -> bool:
    """Whether an hour has passed since the last sweep; claims the next one when it has."""
    global _last_sweep
    with _sweep_lock:
        now = time.monotonic()
        if _last_sweep is not None and now - _last_sweep < SWEEP_EVERY_SECONDS:
            return False
        _last_sweep = now
        return True


def sweep(now: datetime | None = None) -> int:
    """Delete the rows past their expiry with the flows behind them, and the flows past theirs; clear result rows past
    theirs. Answers how many rows were deleted or cleared."""
    global _last_sweep
    with _sweep_lock:
        _last_sweep = time.monotonic()
    now = now or _now()
    with get_db_context() as db:
        expired = select(AssistantTask.id).where(AssistantTask.expires_at <= now)
        removed = (
            db.query(AssistantScratchFlow)
            .filter(AssistantScratchFlow.task_id.in_(expired))
            .delete(synchronize_session=False)
        )
        removed += db.query(AssistantTask).filter(AssistantTask.expires_at <= now).delete(synchronize_session=False)
        removed += (
            db.query(AssistantScratchFlow)
            .filter(AssistantScratchFlow.expires_at <= now)
            .delete(synchronize_session=False)
        )
        removed += (
            db.query(AssistantTask)
            .filter(AssistantTask.result_json.isnot(None), AssistantTask.result_expires_at <= now)
            .update({AssistantTask.result_json: None}, synchronize_session=False)
        )
        db.commit()
    return removed


def close_interrupted() -> int:
    """At startup: a row queued or running for longer than :data:`STALE_AFTER` was left by a process that stopped, so
    it is closed as failed with the error code ``interrupted``; a younger one may be another core's and is left. Answers
    how many."""
    now = _now()
    cutoff = case((AssistantTask.kind == "agent", now - AGENT_STALE_AFTER), else_=now - STALE_AFTER)
    queued = (AssistantTask.status == "queued") & (AssistantTask.created_at < cutoff)
    since = func.coalesce(AssistantTask.started_at, AssistantTask.created_at)
    running = (AssistantTask.status == "running") & (since < cutoff)
    with get_db_context() as db:
        closed = (
            db.query(AssistantTask)
            .filter(or_(queued, running))
            .update(
                {
                    AssistantTask.status: "failed",
                    AssistantTask.error_code: "interrupted",
                    AssistantTask.error_message: INTERRUPTED,
                    AssistantTask.finished_at: _now(),
                },
                synchronize_session=False,
            )
        )
        db.commit()
    return closed


def delete_for_user(db: Session, user_id: int) -> None:
    """Delete the rows ``user_id`` owns and the flows behind them, in the caller's session before its commit (SQLite
    reuses row ids, so a later account given the id inherits none)."""
    db.query(AssistantScratchFlow).filter(AssistantScratchFlow.owner_id == user_id).delete(synchronize_session=False)
    db.query(AssistantTask).filter(AssistantTask.owner_id == user_id).delete(synchronize_session=False)
