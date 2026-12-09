"""The record every AI place writes: one row per request, in the table ``assistant_tasks``.

A row says who asked, where (``kind``), which provider and model answered, what was sent (:class:`Sent`), the usage
(:class:`Usage`), the outcome and the person's verdict. :func:`create` and :func:`finish` refuse a kind or an outcome
the sets below do not list before anything is written; both are plain strings, never a database enum.

A row expires ``ASSISTANT_CONTENT_DAYS`` after it was written and its result rows after :data:`RESULT_HOURS`. A verdict
keeps it :data:`KEPT_DAYS` after the verdict, with the flow behind it, and writes its case: the tables read, each with
its Delta version where it has one, and the columns the code names. Every reader treats a row past ``expires_at`` as
gone; :func:`sweep` deletes those at startup and, at most once an hour, when a row is created. At startup
:func:`close_interrupted` closes the rows a stopped process left queued or running, once they are older than every
clock (:data:`STALE_AFTER`), so a second core on the same database leaves the first one's requests alone.

``ai`` never imports ``assistant``; the assistant's ``tasks`` module writes through this one.
"""

from __future__ import annotations

import ast
import json
import logging
import threading
import time
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import func, or_
from sqlalchemy.orm import Session

from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import AssistantScratchFlow, AssistantTask, CatalogTable

logger = logging.getLogger(__name__)

KINDS: frozenset[str] = frozenset(
    {
        "ask", "profile", "fix_run", "paste_flow", "chat", "explain", "docgen", "lineage", "agent", "simple_build",
        "palette", "ghost", "cron", "node_code", "join_keys", "chart", "dashboard_plan", "dashboard_story",
        "semantic_draft", "semantic_suggest", "semantic_ask", "intent",
    }
)  # fmt: skip
"""The AI places that write a record."""

OUTCOMES: frozenset[str] = frozenset({"answered", "abstain", "explanation", "proposed", "failed", "answer", "refused"})
"""How a request ended. ``answer`` and ``refused`` are the assistant's words from before this set."""

VERDICTS = ("right", "not_right")
CHANGE_ACTIONS = ("accepted", "rejected")
RESULT_HOURS = 24
KEPT_DAYS = 365
SWEEP_EVERY_SECONDS = 3600
LISTED = 50
INTERRUPTED = "Flowfile stopped before this finished. Ask again."
STALE_AFTER = timedelta(minutes=10)
"""Longer than any AI request runs, so a row queued or running this long was left by a process that stopped."""


@dataclass
class Sent:
    """What was sent to the model, in one shape for every place.

    ``level``: ``nothing`` (only the person's own words), ``structure`` (names, types, flow shape, settings without
    data values) or ``values`` (sample rows, statistics, or settings that carry data). ``sources``: one entry per
    table, file, flow or node. ``facts``: the semantic facts used, empty when none. ``calls``: one word per model call.
    """

    level: str = "nothing"
    sources: list[dict[str, Any]] = field(default_factory=list)
    facts: dict[str, Any] = field(default_factory=dict)
    calls: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


class Usage(dict):
    """A request's model calls and tokens: always ``calls``, ``prompt_tokens``, ``completion_tokens`` and
    ``total_tokens``, each starting at 0."""

    KEYS = ("calls", "prompt_tokens", "completion_tokens", "total_tokens")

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


def start(record_id: int) -> None:
    with get_db_context() as db:
        db.query(AssistantTask).filter(AssistantTask.id == record_id).update(
            {AssistantTask.status: "running", AssistantTask.started_at: _now()}, synchronize_session=False
        )
        db.commit()


def finish(
    record_id: int,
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
    finish_state(record_id, outcome=outcome, state=full, result=result, diff_id=diff_id, flow=flow)


def finish_state(
    record_id: int,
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
        row = db.get(AssistantTask, record_id)
        if row is None:
            return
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


def fail(record_id: int, error_code: str, message: str) -> None:
    with get_db_context() as db:
        db.query(AssistantTask).filter(AssistantTask.id == record_id).update(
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


def set_verdict(owner_id: int, record_uuid: str, verdict: str, note: str | None) -> bool | None:
    """Keep the owner's verdict on a finished row: the row and the flow behind it are kept 365 days from now and its
    case is written. ``None`` when there is no such row, ``False`` when it is not finished yet."""
    _checked(verdict, VERDICTS, "verdict")
    with get_db_context() as db:
        row = own_row(db, owner_id, record_uuid)
        if row is None:
            return None
        if row.status != "done":
            return False
        now = _now()
        row.verdict, row.verdict_note, row.verdict_at = verdict, note or None, now
        row.expires_at = now + timedelta(days=KEPT_DAYS)
        flows = db.query(AssistantScratchFlow).filter(AssistantScratchFlow.task_id == row.id).all()
        for flow in flows:
            flow.kept_by, flow.expires_at = "verdict", row.expires_at
        newest = max(flows, key=lambda flow: flow.id, default=None)
        row.case_json = json.dumps(_case(db, row, newest))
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


def list_own(owner_id: int, limit: int = LISTED) -> list[dict[str, Any]]:
    """The owner's rows, newest first, one line each."""
    with get_db_context() as db:
        rows = (
            db.query(AssistantTask)
            .filter(AssistantTask.owner_id == owner_id, AssistantTask.expires_at > _now())
            .order_by(AssistantTask.created_at.desc(), AssistantTask.id.desc())
            .limit(limit)
            .all()
        )
        return [
            {
                "id": row.task_uuid,
                "kind": row.kind,
                "status": row.status,
                "outcome": row.outcome,
                "provider": row.provider,
                "model": row.model,
                "verdict": verdict_of(row),
                "created_at": row.created_at.isoformat() if row.created_at else None,
            }
            for row in rows
        ]


def read(owner_id: int, record_uuid: str) -> dict[str, Any] | None:
    """The owner's row, the part every place has; a place adds its own keys. ``None`` for another person's."""
    with get_db_context() as db:
        row = own_row(db, owner_id, record_uuid)
        if row is None:
            return None
        state = json.loads(row.state_json or "{}")
        return {
            "id": row.task_uuid,
            "kind": row.kind,
            "status": row.status,
            "outcome": row.outcome,
            "request": json.loads(row.request_json or "{}"),
            "provider": row.provider,
            "model": row.model,
            "sent": state.get("sent"),
            "usage": state.get("usage"),
            "flow_id": row.flow_id,
            "diff_id": row.diff_id,
            "change": state.get("change"),
            "verdict": verdict_of(row),
            "error_code": row.error_code,
            "error_message": row.error_message,
            "created_at": row.created_at.isoformat() if row.created_at else None,
            "finished_at": row.finished_at.isoformat() if row.finished_at else None,
        }


def _called(call: ast.Call) -> str | None:
    if isinstance(call.func, ast.Attribute):
        return call.func.attr
    return call.func.id if isinstance(call.func, ast.Name) else None


def _named(code: str | None) -> tuple[set[str], set[str]]:
    """Every string constant of ``code``, and the names its ``col(...)`` calls give."""
    try:
        tree = ast.parse(code or "")
    except SyntaxError:
        return set(), set()
    strings: set[str] = set()
    columns: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            strings.add(node.value)
        elif isinstance(node, ast.Call) and _called(node) == "col":
            columns.update(a.value for a in node.args if isinstance(a, ast.Constant) and isinstance(a.value, str))
    return strings, columns


def _delta_version(table: CatalogTable) -> int | None:
    """The live version of a local Delta table, else ``None``."""
    from flowfile_core.catalog.delta_utils import get_live_delta_version

    path = table.file_path
    if not path or "://" in path or table.table_type == "virtual" or (table.storage_format or "delta") != "delta":
        return None
    try:
        return get_live_delta_version(path)
    except Exception:  # noqa: BLE001
        return None


def _case(db: Session, row: AssistantTask, flow: AssistantScratchFlow | None) -> dict[str, Any]:
    """What a judged answer read: each source with its Delta version where it has one, and the columns the code names
    (of a catalog table the stored columns the code's strings name; of a file the names its ``col(...)`` calls give)."""
    state = json.loads(row.state_json or "{}")
    code = flow.code if flow is not None else state.get("code")
    sources = json.loads(flow.tables_json or "[]") if flow is not None else state.get("tables") or []
    strings, columns = _named(code)
    tables = []
    for source in sources:
        entry = {
            "table_id": source.get("table_id"),
            "name": source.get("name"),
            "path": source.get("path"),
            "delta_version": None,
            "columns": sorted(columns),
        }
        table = db.get(CatalogTable, source["table_id"]) if source.get("table_id") else None
        if table is not None:
            stored = [column["name"] for column in json.loads(table.schema_json or "[]")]
            entry["columns"] = [name for name in stored if name in strings]
            entry["delta_version"] = _delta_version(table)
        tables.append(entry)
    return {"tables": tables}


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
        expired = [row_id for (row_id,) in db.query(AssistantTask.id).filter(AssistantTask.expires_at <= now)]
        removed = 0
        if expired:
            removed += (
                db.query(AssistantScratchFlow)
                .filter(AssistantScratchFlow.task_id.in_(expired))
                .delete(synchronize_session=False)
            )
            removed += db.query(AssistantTask).filter(AssistantTask.id.in_(expired)).delete(synchronize_session=False)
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
    cutoff = _now() - STALE_AFTER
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
