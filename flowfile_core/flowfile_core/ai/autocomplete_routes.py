"""HTTP routes for settings autocomplete.

Mounted under ``/ai`` from :mod:`flowfile_core.ai.routes`. Auth via
``Depends(get_current_active_user)``; the feature-flag gate covers
these through the parent ``ai_router``.

One endpoint:

* ``POST /ai/autocomplete/join_keys`` — proposed
  ``(left_col, right_col)`` pairs for a ``join`` settings panel.

The route is non-streaming JSON — the autocomplete UX wants a fast
synchronous result, not a stream. SSE is used by the chat and agent
surfaces; autocomplete fires on a button click and a per-request SSE
handshake would burn the latency budget.

The provider call path is a pure function in
:mod:`flowfile_core.ai.autocomplete`; this module is the thin route
surface that resolves the flow + provider (:func:`flowfile_core.ai.call.resolve`)
and maps errors onto HTTP status codes.
"""

from __future__ import annotations

import asyncio

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from flowfile_core import flow_file_handler
from flowfile_core.ai import record
from flowfile_core.ai.autocomplete import (
    DEFAULT_TIMEOUT_SECONDS,
    MAX_JOIN_KEY_PAIRS,
    SURFACE,
    JoinKeySuggestionsResponse,
    suggest_join_keys,
)
from flowfile_core.ai.call import resolve
from flowfile_core.ai.data_rule import kept_columns
from flowfile_core.ai.place_record import degraded, node_name, source, write_after
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.database.connection import get_db

router = APIRouter()


class JoinKeyAutocompleteRequest(BaseModel):
    """Body for ``POST /ai/autocomplete/join_keys``."""

    flow_id: int = Field(ge=0)
    left_node_id: int | str
    right_node_id: int | str
    how: str = Field(default="inner", min_length=1, max_length=32)
    provider: str | None = Field(default=None, min_length=1)
    model: str | None = None
    max_pairs: int = Field(
        default=MAX_JOIN_KEY_PAIRS,
        ge=1,
        le=20,
    )
    timeout: float = Field(
        default=DEFAULT_TIMEOUT_SECONDS,
        gt=0.0,
        le=10.0,
    )


def _resolve_flow(flow_id: int, user_id: int):
    flow = flow_file_handler.get_flow(flow_id, user_id)
    if flow is None:
        raise HTTPException(status_code=404, detail=f"Flow {flow_id} not found")
    return flow


@router.post(
    "/autocomplete/join_keys",
    response_model=JoinKeySuggestionsResponse,
    tags=["ai"],
)
async def autocomplete_join_keys(
    body: JoinKeyAutocompleteRequest,
    background: BackgroundTasks,
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),
) -> JoinKeySuggestionsResponse:
    """Return proposed ``(left_col, right_col)`` join-key pairs.

    Errors:

    * ``404`` — flow or provider unknown.
    * ``409`` — ``AI_NOT_SET_UP``: no provider and no on-device model can answer.
    * ``422`` — Pydantic validation (negative ``flow_id``, etc.).
    * ``503`` — ``FEATURE_FLAG_AI`` is off (inherited from the parent router).

    Pairs that cite columns missing from either upstream are filtered
    server-side; the response is always grounded against the actual
    upstream schemas. Every answer carries ``record_id``, its AI record,
    written once the answer has gone.
    """
    flow = _resolve_flow(body.flow_id, current_user.id)
    provider = resolve(db, current_user.id, provider=body.provider, model=body.model, surface=SURFACE)
    usage = record.Usage()
    kept = await asyncio.to_thread(kept_columns, db, flow, current_user.id)
    response = await suggest_join_keys(
        flow,
        body.left_node_id,
        body.right_node_id,
        body.how,
        provider=provider,
        max_pairs=body.max_pairs,
        user_id=current_user.id,
        timeout=body.timeout,
        usage=usage,
        kept_columns=kept,
    )
    response.record_id = write_after(
        background,
        owner_id=current_user.id,
        kind="join_keys",
        request={"left_node_id": body.left_node_id, "right_node_id": body.right_node_id, "how": body.how},
        provider=provider,
        sent=record.Sent(
            level="structure",
            sources=[source(node_name(flow.get_node(i)), "node") for i in (body.left_node_id, body.right_node_id)],
            calls=["join_keys"] * usage["calls"],
        ),
        usage=usage,
        failed=degraded(response.reason) if response.degraded else None,
        state={"pairs": len(response.key_pairs)},
        flow_id=body.flow_id,
    )
    return response


__all__ = ["router"]
