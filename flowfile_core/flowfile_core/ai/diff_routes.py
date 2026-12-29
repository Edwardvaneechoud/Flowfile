"""HTTP routes for ``GraphDiff`` staging.

Mounted under ``/ai`` from :mod:`flowfile_core.ai.routes`. Auth via
``Depends(get_current_active_user)``; the feature-flag gate covers
all three endpoints through the parent ``ai_router``.

Three endpoints:

* ``POST /ai/diff/stage`` — replay a list of staged tool results through
  the executor (``execute_tool_call(mode="stage")``) as the caller and
  register the :class:`flowfile_core.ai.diff.GraphDiff` the replay
  builds, owned by the caller. Settings, audit ids and ``user_id`` the
  client sent are never taken as given. Returns the ``diff_id``.
* ``POST /ai/diff/{diff_id}/accept`` — drift check, atomic apply via
  :func:`flowfile_core.ai.diff.apply_diff`, and one-transaction flip
  of every collected ``audit_id`` of the caller's to ``"accepted"`` via
  :func:`flowfile_core.ai.audit.update_diff_action`.
* ``POST /ai/diff/{diff_id}/reject`` — flip every collected
  ``audit_id`` of the caller's to ``"rejected"``, pop from the store,
  no graph mutation.

Accepting or rejecting is also noted on the AI record that holds the
diff, when one does (:func:`flowfile_core.ai.record.note_change`).

A diff is accepted or rejected only by its owner; anyone else, and every
caller of a diff with no owner, gets the same 404 as an unknown id.

Error mapping:

* ``404`` — unknown ``diff_id`` or another person's; flow not found.
* ``409`` — drift detected before mutation: a referenced node is
  missing, or a node the diff modifies or deletes was edited since
  staging (diff stays in store).
* ``422`` — Pydantic validation; cross-flow id mismatch; a staged op the
  executor refuses on replay; an op the node policy refuses at accept;
  staged-diff inconsistency (staged connection references a node id
  that's neither live nor in the diff's additions; diff stays in store);
  mid-batch raise (graph is rolled back; diff stays in store so user
  can fix-and-retry).
* ``503`` — ``FEATURE_FLAG_AI`` off (inherited router-level).
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from flowfile_core import flow_file_handler
from flowfile_core.ai import audit, diff, record, sessions
from flowfile_core.ai.context.catalog_targets import NotWritable
from flowfile_core.ai.tools.dry_run import DryRunCache
from flowfile_core.ai.tools.executor import InsertionContext, execute_tool_call
from flowfile_core.ai.tools.predictor import ZeroRowBudget
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.database.connection import SessionLocal, get_db

router = APIRouter()


_GRAPH_PREFIX = "flowfile.graph."
_ADD_PREFIX = "flowfile.graph.add_"
_CONNECT_NAME = "flowfile.graph.connect"
_DELETE_NODE_NAME = "flowfile.graph.delete_node"
_DELETE_CONNECTION_NAME = "flowfile.graph.delete_connection"
_UPDATE_SETTINGS_NAME = "flowfile.graph.update_node_settings"


# Request / response shapes


class StagedToolResult(BaseModel):
    """One staged tool call from a prior ``execute_tool_call(mode="stage")``.

    Mirrors the subset of :class:`ToolExecutionResult` the staging
    route actually needs: tool name (for dispatch), audit id (for
    accept/reject flip), and the per-op ``staged_node_payload`` shape
    the executor emits.
    """

    tool_name: str = Field(min_length=1)
    audit_id: int | None = None
    staged_node_payload: dict[str, Any] = Field(default_factory=dict)


class StageDiffRequest(BaseModel):
    """Body for ``POST /ai/diff/stage``."""

    session_id: sessions.SessionId
    flow_id: int = Field(ge=0)
    staged_results: list[StagedToolResult] = Field(default_factory=list)
    rationale: str | None = Field(default=None, max_length=2_000)


class StageDiffResponse(BaseModel):
    """Response from ``POST /ai/diff/stage``."""

    diff_id: str
    op_count: int


class AcceptDiffRequest(BaseModel):
    """Body for ``POST /ai/diff/{diff_id}/accept``.

    The route already knows the diff's ``flow_id`` from the registered
    record; the body's ``flow_id`` is a redundancy check that catches the
    "client sends wrong id" class of bug — it must match the stored value
    or 422.
    """

    flow_id: int = Field(ge=0)


class AcceptDiffResponse(BaseModel):
    """Response from ``POST /ai/diff/{diff_id}/accept``."""

    status: Literal["accepted"] = "accepted"
    diff_id: str
    applied_node_ids: list[int]
    applied_connection_count: int
    removed_node_ids: list[int]
    removed_connection_count: int
    audit_ids_updated: list[int]
    history_action: str = "batch"


class RejectDiffResponse(BaseModel):
    """Response from ``POST /ai/diff/{diff_id}/reject``."""

    status: Literal["rejected"] = "rejected"
    diff_id: str
    audit_ids_updated: list[int]


# Helpers


def _resolve_flow(flow_id: int, user_id: int):
    flow = flow_file_handler.get_flow(flow_id, user_id)
    if flow is None:
        raise HTTPException(status_code=404, detail=f"Flow {flow_id} not found")
    return flow


def _flat_connection(connection: Any) -> dict[str, Any]:
    """A staged ``NodeConnection`` dump as the flat arguments the connect tools take."""
    if not isinstance(connection, dict):
        raise ValueError("a connection payload must be an object")
    to_side = connection.get("input_connection") or {}
    from_side = connection.get("output_connection") or {}
    return {
        "from_node_id": from_side.get("node_id"),
        "to_node_id": to_side.get("node_id"),
        "input_class": to_side.get("connection_class", "input-0"),
        "output_class": from_side.get("connection_class", "output-0"),
    }


def _as_tool_call(entry: StagedToolResult) -> tuple[dict[str, Any], InsertionContext]:
    """The tool arguments and insertion context a staged payload describes, for replaying it through the executor."""
    payload = entry.staged_node_payload
    if entry.tool_name.startswith(_ADD_PREFIX):
        settings = payload.get("settings")
        if not isinstance(settings, dict):
            raise ValueError(f"{entry.tool_name}: the payload holds no settings object")
        context = diff.StagedInsertionContext(**(payload.get("insertion_context") or {}))
        return dict(settings), InsertionContext(**context.model_dump())
    if entry.tool_name == _UPDATE_SETTINGS_NAME:
        if payload.get("kind") != "modification":
            raise ValueError(f"update_node_settings payload missing kind='modification': {payload!r}")
        return {"node_id": payload.get("node_id"), "settings": payload.get("new_settings") or {}}, InsertionContext()
    if entry.tool_name == _CONNECT_NAME:
        return _flat_connection(payload.get("connection")), InsertionContext()
    if entry.tool_name == _DELETE_NODE_NAME:
        return {"node_id": payload.get("delete_node_id")}, InsertionContext()
    if entry.tool_name == _DELETE_CONNECTION_NAME:
        return _flat_connection(payload.get("delete_connection")), InsertionContext()
    if entry.tool_name.startswith(_GRAPH_PREFIX):
        raise ValueError(f"unsupported graph op for diff staging: {entry.tool_name!r}")
    raise ValueError(f"diff staging only accepts flowfile.graph.* tools; got {entry.tool_name!r}")


def _replay_staged_results(flow, body: StageDiffRequest, user_id: int) -> list[diff.StagedToolEntry]:
    """Run each staged op through the executor in stage mode as ``user_id``, in order.

    The executor validates, stamps the caller on every node and applies the node policy, and writes its own audit
    rows; the client's settings, audit ids and ``user_id`` are never kept. Each op is checked against the ones before
    it as in the run that staged them: it gets the steps staged so far and the columns the changed ones will have,
    and one that changes or takes back a staged step does so. Raises ``HTTPException(422)`` for the first op that
    does not parse or that the executor refuses.
    """
    from flowfile_core.ai.agents.planner.loop import _changed_step, _keep_staged, _staged_changes, _staged_steps
    from flowfile_core.ai.agents.planner.staged_schemas import (
        _collect_staged_upstream_schemas,
        predict_again_below,
        staged_inputs,
    )

    cache = DryRunCache()
    run_budget = ZeroRowBudget()
    replayed = SimpleNamespace(staged_results=[], staged_node_ids=[], withdrawn_node_ids=[])
    for index, entry in enumerate(body.staged_results):
        try:
            tool_args, context = _as_tool_call(entry)
        except (TypeError, ValueError) as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        staged_steps, changes = _staged_steps(replayed), _staged_changes(replayed)
        result = execute_tool_call(
            flow_id=flow.flow_id,
            tool_name=entry.tool_name,
            tool_args=tool_args,
            insertion_context=context,
            session_id=body.session_id,
            user_id=user_id,
            mode="stage",
            flow=flow,
            dry_run_cache=cache,
            run_budget=run_budget,
            audit_meta={
                "staged_node_ids_at_stage": sorted(staged_steps),
                "staged_modified_node_ids_at_stage": sorted(changes),
            },
            extra_upstream_schemas=_collect_staged_upstream_schemas(replayed, flow, run_budget=run_budget) or None,
            staged_steps=staged_steps,
            staged_changes=changes,
            staged_inputs=staged_inputs(replayed, flow),
        )
        took_back = {"withdrawn_node_id", "reverted_node_id"}.intersection(result.extra)
        if result.status not in ("staged", "warned") or (result.staged_node_payload is None and not took_back):
            reason = result.refusal_detail or result.refusal_reason or "refused"
            raise HTTPException(status_code=422, detail=f"staged_results[{index}] ({entry.tool_name}): {reason}")
        _keep_staged(replayed, entry.tool_name, result)
        if entry.tool_name == _UPDATE_SETTINGS_NAME and (changed := _changed_step(result)) is not None:
            predict_again_below(replayed, flow, changed, run_budget=run_budget)
    return replayed.staged_results


def _owned_diff(diff_id: str, user_id: int) -> diff.GraphDiff:
    """The stored diff when ``user_id`` owns it; otherwise the 404 an unknown id gets."""
    graph_diff = diff.get_diff(diff_id)
    if graph_diff is None or graph_diff.user_id is None or graph_diff.user_id != user_id:
        raise HTTPException(status_code=404, detail=f"Unknown diff_id {diff_id!r}")
    return graph_diff


def _flip_audit_actions(audit_ids: list[int], action: audit.DiffAction, user_id: int) -> list[int]:
    """Update ``diff_action`` on every audit row of ``user_id``'s under one DB transaction.

    Returns the subset of ``audit_ids`` that resolved to a row of theirs;
    stale ids (DB reset between staging and accept) and another person's
    rows are skipped silently rather than failing the request.
    """
    if not audit_ids:
        return []
    updated: list[int] = []
    with SessionLocal() as session:
        for aid in audit_ids:
            row = audit.update_diff_action(aid, action, user_id=user_id, db=session)
            if row is not None:
                updated.append(aid)
        session.commit()
    return updated


# Routes


@router.post("/diff/stage", response_model=StageDiffResponse, tags=["ai"])
async def stage_diff(
    body: StageDiffRequest,
    current_user=Depends(get_current_active_user),
) -> StageDiffResponse:
    """Register a :class:`GraphDiff` built by replaying a list of staged tool results as the caller.

    Each result names a tool and the payload ``execute_tool_call(mode="stage")`` emits for it; the route runs
    the tool again through the executor as the caller, so the diff holds only what the executor staged now.

    Errors:

    * ``404`` — ``flow_id`` is not open in the caller's session.
    * ``422`` — unsupported tool name / bad payload shape, or an op the executor refuses.
    * ``503`` — ``FEATURE_FLAG_AI`` off.
    """
    flow = _resolve_flow(body.flow_id, current_user.id)
    # The executor's schema prediction and graph reads are synchronous; keep them off the event loop.
    entries = await asyncio.to_thread(_replay_staged_results, flow, body, current_user.id)
    try:
        bundled = diff.bundle_staged_results(entries)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    graph_diff = bundled.model_copy(
        update={
            "session_id": body.session_id,
            "flow_id": body.flow_id,
            "rationale": body.rationale,
            "user_id": current_user.id,
            "surface": "diff_stage",
        }
    )
    diff_id = diff.register_diff(graph_diff)
    return StageDiffResponse(diff_id=diff_id, op_count=graph_diff.op_count)


@router.post(
    "/diff/{diff_id}/accept",
    response_model=AcceptDiffResponse,
    tags=["ai"],
)
async def accept_diff(
    diff_id: str,
    body: AcceptDiffRequest,
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),  # noqa: ARG001 — surfaces 503 + ensures session import path
) -> AcceptDiffResponse:
    """Apply ``diff_id`` atomically and flip every audit row to ``"accepted"``.

    Errors:

    * ``404`` — unknown ``diff_id``, another person's or one with no
      owner; or stored ``flow_id`` is not open in the caller's session.
    * ``409`` — drift (one or more referenced node ids missing, or a
      node the diff modifies or deletes edited since staging), or the
      flow is busy with another edit. Diff stays in the store so the
      user can fix the underlying graph and retry.
      An accept claims the diff before applying it, so a second accept of the same diff is the unknown diff's
      ``404`` while the first holds it or after it applied; an apply that fails puts the diff back.
    * ``422`` — body ``flow_id`` doesn't match the stored diff's
      ``flow_id``; staged-diff inconsistency (a staged connection
      references a node id that's neither live nor in this diff's
      additions; diff stays in store so the user can Reject and ask
      the agent to retry); or mid-batch raise during apply (graph is
      rolled back; diff stays in store).
    * ``503`` — ``FEATURE_FLAG_AI`` off.
    """
    graph_diff = _owned_diff(diff_id, current_user.id)
    if body.flow_id != graph_diff.flow_id:
        raise HTTPException(
            status_code=422,
            detail=(f"flow_id mismatch: body says {body.flow_id}, " f"diff was staged for {graph_diff.flow_id}"),
        )

    flow = _resolve_flow(graph_diff.flow_id, current_user.id)

    # Claimed before it is applied, so a second accept finds it decided; an apply that fails puts it back.
    graph_diff = diff.pop_diff(diff_id)
    if graph_diff is None:
        raise HTTPException(status_code=404, detail=f"Unknown diff_id {diff_id!r}")
    applied = False
    try:
        # Synchronous graph work under the flow's edit lock, which must never be taken on the event loop.
        result = await asyncio.to_thread(diff.apply_diff, flow, graph_diff)
        applied = True
    except diff.DiffDriftError as exc:
        raise HTTPException(
            status_code=409,
            detail={
                "error": "diff_drift",
                "missing_node_ids": exc.missing_node_ids,
                "diff_id": diff_id,
            },
        ) from exc
    except diff.DiffNodeChangedError as exc:
        names = ", ".join(str(node_id) for node_id in exc.node_ids)
        raise HTTPException(
            status_code=409,
            detail={
                "error": "node_changed",
                "node_ids": exc.node_ids,
                "diff_id": diff_id,
                "message": f"Node {names} was edited after this change was staged. Rebuild on the current flow.",
            },
        ) from exc
    except diff.DiffInconsistentError as exc:
        raise HTTPException(
            status_code=422,
            detail={
                "error": "diff_inconsistent",
                "missing_endpoints": [[eid, role] for eid, role in exc.missing_endpoints],
                "diff_id": diff_id,
            },
        ) from exc
    except diff.DiffRefusedError as exc:
        raise HTTPException(
            status_code=422,
            detail={
                "error": "node_policy",
                "refused": [{"node_id": nid, "node_type": nt, "operation": op} for nid, nt, op in exc.refused],
                "diff_id": diff_id,
            },
        ) from exc
    except NotWritable as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(
            status_code=422,
            detail=f"apply_diff failed: {exc}",
        ) from exc
    finally:
        if not applied:
            diff.register_diff(graph_diff)

    updated = _flip_audit_actions(result.audit_ids, "accepted", current_user.id)
    await asyncio.to_thread(record.note_change, diff_id, "accepted")
    return AcceptDiffResponse(
        diff_id=diff_id,
        applied_node_ids=result.applied_node_ids,
        applied_connection_count=result.applied_connection_count,
        removed_node_ids=result.removed_node_ids,
        removed_connection_count=result.removed_connection_count,
        audit_ids_updated=updated,
        history_action=result.history_action,
    )


@router.post(
    "/diff/{diff_id}/reject",
    response_model=RejectDiffResponse,
    tags=["ai"],
)
async def reject_diff(
    diff_id: str,
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),  # noqa: ARG001 — ensures session import path
) -> RejectDiffResponse:
    """Discard ``diff_id`` and flip every audit row to ``"rejected"``.

    No graph mutation happens — the diff was never applied. The audit
    trail records the user's verdict so the pass-rate aggregator and
    cost-per-flow tooling can subtract rejected proposals from the
    "accepted diffs" denominator.

    Errors:

    * ``404`` — unknown ``diff_id``, another person's or one with no owner.
    * ``503`` — ``FEATURE_FLAG_AI`` off.
    """
    _owned_diff(diff_id, current_user.id)
    graph_diff = diff.pop_diff(diff_id)
    if graph_diff is None:
        raise HTTPException(status_code=404, detail=f"Unknown diff_id {diff_id!r}")
    audit_ids = diff.collect_audit_ids(graph_diff)
    updated = _flip_audit_actions(audit_ids, "rejected", current_user.id)
    await asyncio.to_thread(record.note_change, diff_id, "rejected")
    return RejectDiffResponse(diff_id=diff_id, audit_ids_updated=updated)


__all__ = [
    "AcceptDiffRequest",
    "AcceptDiffResponse",
    "RejectDiffResponse",
    "StageDiffRequest",
    "StageDiffResponse",
    "StagedToolResult",
    "router",
]
