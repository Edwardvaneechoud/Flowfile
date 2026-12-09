"""A place's record (:mod:`flowfile_core.ai.record`), written so that it never makes the place fail.

:func:`open_record` writes the row before the model is asked and :func:`close_record` or :func:`fail_record` ends it,
for a request that takes its time (the agent, Simple build). :func:`write_after` is for the quick helpers: the answer
carries the record's id at once and the row is written once the answer has gone. Every write is logged when it fails
and never raised. The id the browser gets (``record_id``) is the row's uuid.
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass
from typing import Any

from fastapi import BackgroundTasks

from flowfile_core.ai import record
from flowfile_core.ai.providers.base import Provider
from flowfile_core.database.connection import get_db_context

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Opened:
    """A written record: ``id`` for the writes after, ``uuid`` for the browser."""

    id: int
    uuid: str


def _names(provider: Provider) -> tuple[str | None, str | None]:
    return getattr(provider, "name", None), getattr(provider, "model", None)


def open_record(
    *, owner_id: int, kind: str, request: dict[str, Any], provider: Provider, flow_id: int | None = None
) -> Opened | None:
    """A running record of ``kind``, or ``None`` when it could not be written."""
    name, model = _names(provider)
    try:
        with get_db_context() as db:
            row = record.create(
                db, owner_id=owner_id, kind=kind, request=request, provider=name, model=model, flow_id=flow_id
            )
            opened = Opened(row.id, row.task_uuid)
        record.start(opened.id)
        return opened
    except Exception:  # noqa: BLE001
        logger.exception("Could not write the %s record", kind)
        return None


def close_record(
    opened: Opened | None,
    *,
    outcome: str,
    sent: record.Sent,
    usage: dict[str, int],
    state: dict[str, Any] | None = None,
    diff_id: str | None = None,
) -> None:
    if opened is None:
        return
    try:
        record.finish(
            opened.id, outcome=outcome, state=state or {}, sent=sent, usage=record.Usage(usage), diff_id=diff_id
        )
    except Exception:  # noqa: BLE001
        logger.exception("Could not finish the AI record %s", opened.id)


def fail_record(opened: Opened | None, error_code: str, message: str) -> None:
    if opened is None:
        return
    try:
        record.fail(opened.id, error_code, message)
    except Exception:  # noqa: BLE001
        logger.exception("Could not close the failed AI record %s", opened.id)


def _write(
    record_uuid: str,
    *,
    owner_id: int,
    kind: str,
    request: dict[str, Any],
    names: tuple[str | None, str | None],
    flow_id: int | None,
    sent: record.Sent,
    usage: dict[str, int],
    outcome: str | None,
    failed: tuple[str, str] | None,
    state: dict[str, Any] | None,
    diff_id: str | None,
) -> None:
    try:
        with get_db_context() as db:
            row = record.create(
                db, owner_id=owner_id, kind=kind, request=request, provider=names[0], model=names[1], flow_id=flow_id
            )
            row.task_uuid = record_uuid
            db.commit()
            row_id = row.id
        if failed is not None:
            record.fail(row_id, *failed)
        else:
            usage_counts = record.Usage(usage)
            record.finish(
                row_id, outcome=outcome or "answered", state=state or {}, sent=sent, usage=usage_counts, diff_id=diff_id
            )
    except Exception:  # noqa: BLE001
        logger.exception("Could not write the %s record", kind)


def write_after(
    background: BackgroundTasks,
    *,
    owner_id: int,
    kind: str,
    request: dict[str, Any],
    provider: Provider,
    sent: record.Sent,
    usage: dict[str, int],
    outcome: str | None = None,
    failed: tuple[str, str] | None = None,
    state: dict[str, Any] | None = None,
    diff_id: str | None = None,
    flow_id: int | None = None,
) -> str:
    """The id of a record written once the answer has gone: finished with ``outcome``, or failed with ``failed``
    (error code, message)."""
    record_uuid = str(uuid.uuid4())
    background.add_task(
        _write,
        record_uuid,
        owner_id=owner_id,
        kind=kind,
        request=request,
        names=_names(provider),
        flow_id=flow_id,
        sent=sent,
        usage=dict(usage),
        outcome=outcome,
        failed=failed,
        state=state,
        diff_id=diff_id,
    )
    return record_uuid


def degraded(reason: str | None) -> tuple[str, str]:
    """The failure a degraded answer is recorded with."""
    code = reason or "degraded"
    return code, f"The answer could not be used ({code})."


def source(name: str, kind: str, columns: int = 0) -> dict[str, Any]:
    """One entry of :attr:`record.Sent.sources`; these places sample no rows and keep no column back."""
    return {"name": name, "kind": kind, "columns": columns, "rows_sampled": 0, "columns_kept_back": 0}


__all__ = ["Opened", "close_record", "degraded", "fail_record", "open_record", "source", "write_after"]
