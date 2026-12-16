"""A place's record (:mod:`flowfile_core.ai.record`), written so that it never makes the place fail; every AI place
writes through these.

:func:`write_record` writes the row on the caller's session before the model is asked (the streamed assist places,
charts, dashboards and the semantic AI), :func:`open_record` writes and starts it on a session of its own (the agent,
Simple build), and :func:`close_record` or :func:`fail_record` ends it. :func:`write_after` is for the quick helpers:
the answer carries the record's id at once and the row is written once the answer has gone. Every write is logged
when it fails and never raised. Where sharing is on no record is written, so a place gets ``None`` and sends no id.
The id the browser gets (``record_id``) is the row's uuid.
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from fastapi import BackgroundTasks
from sqlalchemy.orm import Session

from flowfile_core.ai import record
from flowfile_core.ai.providers.base import Provider
from flowfile_core.auth.sharing import sharing_enabled
from flowfile_core.database.connection import get_db_context

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Opened:
    """A written record: ``id`` and ``uuid`` for the writes after, which change nothing once the record was forgotten
    (its id may be another record's then), ``uuid`` for the browser."""

    id: int
    uuid: str


def _names(provider: Provider) -> tuple[str | None, str | None]:
    return getattr(provider, "name", None), getattr(provider, "model", None)


def write_record(
    db: Session,
    *,
    owner_id: int,
    kind: str,
    request: dict[str, Any],
    provider: Provider | Any,
    model: str | None = None,
    flow_id: int | None = None,
) -> Opened | None:
    """A queued record of ``kind``, written on ``db``; ``model`` when the provider's own does not name it. ``None``
    where sharing is on, or when it could not be written (logged, and ``db`` rolled back)."""
    name, own_model = _names(provider)
    try:
        row = record.create(
            db, owner_id=owner_id, kind=kind, request=request, provider=name, model=model or own_model, flow_id=flow_id
        )
    except Exception:  # noqa: BLE001
        logger.exception("Could not write the %s record", kind)
        try:
            db.rollback()
        except Exception:  # noqa: BLE001
            logger.debug("rollback after a failed record write raised", exc_info=True)
        return None
    return Opened(row.id, row.task_uuid) if row is not None else None


def open_record(
    *,
    owner_id: int,
    kind: str,
    request: dict[str, Any],
    provider: Provider,
    flow_id: int | None = None,
    flow: Any = None,
) -> Opened | None:
    """A running record of ``kind``, on a session of its own; with ``flow``, its request keeps the flow's name as the
    Designer's tab shows it (:func:`flow_name`). ``None`` where sharing is on or when it could not be written."""
    try:
        if flow is not None:
            request = {**request, "flow_name": flow_name(flow)}
        with get_db_context() as db:
            opened = write_record(db, owner_id=owner_id, kind=kind, request=request, provider=provider, flow_id=flow_id)
        if opened is not None:
            record.start(opened.id, opened.uuid)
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
    result: dict[str, Any] | None = None,
) -> str | None:
    """The record finished; answers the id the browser gets, ``None`` without a record or when it could not be
    finished (logged)."""
    if opened is None:
        return None
    try:
        record.finish(
            opened.id,
            opened.uuid,
            outcome=outcome,
            state=state or {},
            sent=sent,
            usage=record.Usage(usage),
            result=result,
            diff_id=diff_id,
        )
    except Exception:  # noqa: BLE001
        logger.exception("Could not finish the AI record %s", opened.id)
        return None
    return opened.uuid


def fail_record(opened: Opened | None, error_code: str, message: str) -> None:
    if opened is None:
        return
    try:
        record.fail(opened.id, opened.uuid, error_code, message)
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
            if row is None:
                return
            row.task_uuid = record_uuid
            db.commit()
            row_id = row.id
        if failed is not None:
            record.fail(row_id, record_uuid, *failed)
        else:
            usage_counts = record.Usage(usage)
            record.finish(
                row_id,
                record_uuid,
                outcome=outcome or "answered",
                state=state or {},
                sent=sent,
                usage=usage_counts,
                diff_id=diff_id,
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
) -> str | None:
    """The id of a record written once the answer has gone: finished with ``outcome``, or failed with ``failed``
    (error code, message). ``None``, and nothing written, where sharing is on."""
    if sharing_enabled():
        return None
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


def node_name(node: Any) -> str:
    """A node as the canvas and its chip above the box name it: its node type's display name ("Filter data"), never
    an internal name or an id; "This node" when it has none."""
    return getattr(getattr(node, "node_template", None), "name", None) or "This node"


def type_name(node_type: str | None) -> str:
    """A node type by the display name :func:`node_name` reads, its template's in the node store; "This node" when
    it has none."""
    from flowfile_core.configs import node_store

    return getattr(node_store.node_dict.get(node_type or ""), "name", None) or "This node"


MAX_NAMED_STEPS = 12


def staged_steps(diff: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """A staged change (a ``GraphDiff`` as its closing event or build result carries it) as a record keeps it: the
    steps it adds by node type name, in order, at most :data:`MAX_NAMED_STEPS`, and how many it changes and removes.
    Names and counts only: no setting, column or value. ``None`` without a change."""
    if not diff:
        return None
    added = [type_name(addition.get("node_type")) for addition in diff.get("additions") or []]
    return {
        "added": added[:MAX_NAMED_STEPS],
        "changed": len(diff.get("modifications") or []),
        "removed": len(diff.get("deletions") or []),
    }


def flow_name(flow: Any) -> str | None:
    """The flow's name as the Designer's tab shows it: the name its catalog registration gives it, else its own;
    ``None`` when it has neither."""
    from flowfile_core.flowfile.catalog_helpers import resolve_display_name

    settings = flow.flow_settings
    return resolve_display_name(settings.path or settings.save_location) or settings.name or None


__all__ = [
    "MAX_NAMED_STEPS",
    "Opened",
    "close_record",
    "degraded",
    "fail_record",
    "flow_name",
    "node_name",
    "open_record",
    "source",
    "staged_steps",
    "type_name",
    "write_after",
    "write_record",
]
