"""HTTP route for the Cmd+K command palette.

Mounted under ``/ai`` from :mod:`flowfile_core.ai.routes`. Auth via
``Depends(get_current_active_user)``; the feature-flag gate covers
this through the parent ``ai_router``.

The route resolves the flow + provider identically to the
autocomplete routes, then calls
:func:`flowfile_core.ai.command_palette.run_command_palette`. That
function never raises — soft failures become a 200 response with
``degraded=true``. The route still maps the obvious 4xx cases up
front:

* ``404`` — unknown provider name.
* ``409`` — ``AI_NOT_SET_UP`` (:func:`flowfile_core.ai.call.resolve`).
* ``422`` — flow not found; Pydantic validation; missing-required-fields.
* ``503`` — ``FEATURE_FLAG_AI`` off (inherited router-level).

Once the LLM call starts, every soft failure surfaces inside the
:class:`CommandPaletteResponse` so the frontend renders a single
error state. The diff (if any) is registered with the ``DiffStore``
before the response is returned, so the frontend's call to
``useAiDiffStore.setCurrentDiff(response.diff)`` is enough to wire
up accept/reject without an extra round-trip.
"""

from __future__ import annotations

import asyncio
import uuid

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException
from sqlalchemy.orm import Session

from flowfile_core import flow_file_handler
from flowfile_core.ai import record
from flowfile_core.ai.call import resolve
from flowfile_core.ai.command_palette import (
    SURFACE,
    CommandPaletteRequest,
    CommandPaletteResponse,
    run_command_palette,
)
from flowfile_core.ai.data_rule import kept_columns, may_send_values
from flowfile_core.ai.place_record import degraded, source, write_after
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.database.connection import get_db

router = APIRouter()


def _resolve_flow(flow_id: int, user_id: int):
    flow = flow_file_handler.get_flow(flow_id, user_id)
    if flow is None:
        raise HTTPException(status_code=422, detail=f"Flow {flow_id} not found")
    return flow


@router.post(
    "/command_palette",
    response_model=CommandPaletteResponse,
    tags=["ai"],
)
async def submit_command_palette(
    body: CommandPaletteRequest,
    background: BackgroundTasks,
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),
) -> CommandPaletteResponse:
    """Run one Cmd+K command-palette request and return the staged diff.

    The route is thin — provider resolution + flow resolution + thin
    error mapping. The actual LLM call + executor staging + diff
    register all happen inside :func:`run_command_palette`.

    Errors before the LLM call:

    * ``404`` — unknown provider.
    * ``409`` — ``AI_NOT_SET_UP``.
    * ``422`` — flow not found; Pydantic validation.
    * ``503`` — ``FEATURE_FLAG_AI`` off (inherited).

    After the LLM call: soft failures are returned as 200 with
    ``degraded=true``. See :class:`CommandPaletteResponse`. Every answer
    carries ``record_id``, its AI record, written once the answer has gone.
    """
    flow = _resolve_flow(body.flow_id, current_user.id)
    provider = resolve(db, current_user.id, provider=body.provider, model=body.model, surface=SURFACE)

    session_id = body.session_id or f"cmdk-{uuid.uuid4().hex[:12]}"

    usage = record.Usage()
    send_values = may_send_values(body.send_values, provider)
    kept = await asyncio.to_thread(kept_columns, db, flow, current_user.id)
    response = await run_command_palette(
        flow,
        prompt=body.prompt,
        provider=provider,
        session_id=session_id,
        user_id=int(current_user.id),
        selected_node_ids=body.selected_node_ids,
        insertion_context=body.insertion_context,
        max_tokens=body.max_tokens,
        timeout=body.timeout,
        usage=usage,
        send_values=send_values,
        kept_columns=kept,
    )
    shown = bool(flow.nodes)
    response.record_id = write_after(
        background,
        owner_id=current_user.id,
        kind="palette",
        request={"prompt": body.prompt, "send_values": body.send_values},
        provider=provider,
        sent=record.Sent(
            level="nothing" if not shown else "values" if send_values else "structure",
            sources=[source(flow.flow_settings.name or f"Flow {flow.flow_id}", "flow")] if shown else [],
            calls=["palette"] * usage["calls"],
        ),
        usage=usage,
        outcome="proposed",
        failed=degraded(response.reason) if response.degraded else None,
        state={"op_count": response.op_count, "refused": len(response.refused)},
        diff_id=response.diff_id,
        flow_id=body.flow_id,
    )
    return response


__all__ = ["router"]
