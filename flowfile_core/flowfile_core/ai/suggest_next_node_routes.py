"""HTTP route for edge ghost-node suggestions.

Mounted under ``/ai`` from :mod:`flowfile_core.ai.routes`. Auth via
``Depends(get_current_active_user)``; the feature-flag gate covers
this through the parent ``ai_router``.

Single endpoint:

* ``POST /ai/suggest_next_node`` — JSON-in, JSON-out
  (non-streaming). The ghost-node UX wants a fast synchronous
  result; SSE handshake overhead isn't worth it for a sub-4s call.

The provider call lives in :mod:`flowfile_core.ai.suggest_next_node`;
this module is the thin route surface that resolves the flow + provider
(:func:`flowfile_core.ai.call.resolve`) and maps errors onto HTTP status codes.
"""

from __future__ import annotations

import asyncio

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from flowfile_core import flow_file_handler
from flowfile_core.ai import record
from flowfile_core.ai.call import resolve
from flowfile_core.ai.data_rule import kept_columns
from flowfile_core.ai.place_record import degraded, node_name, source, write_after
from flowfile_core.ai.suggest_next_node import (
    DEFAULT_TIMEOUT_SECONDS,
    MAX_SUGGESTIONS,
    SURFACE,
    NextNodeSuggestionsResponse,
    suggest_next_node,
)
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.database.connection import get_db

router = APIRouter()


class SuggestNextNodeRequest(BaseModel):
    """Body for ``POST /ai/suggest_next_node``."""

    flow_id: int = Field(ge=0)
    upstream_node_id: int | str
    """The node whose outgoing edge stub is being hovered."""
    provider: str | None = Field(default=None, min_length=1)
    model: str | None = None
    intent: str | None = Field(default=None, max_length=500)
    max_suggestions: int = Field(default=MAX_SUGGESTIONS, ge=1, le=10)
    timeout: float = Field(default=DEFAULT_TIMEOUT_SECONDS, gt=0.0, le=60.0)


def _resolve_flow(flow_id: int, user_id: int):
    flow = flow_file_handler.get_flow(flow_id, user_id)
    if flow is None:
        raise HTTPException(status_code=404, detail=f"Flow {flow_id} not found")
    return flow


@router.post(
    "/suggest_next_node",
    response_model=NextNodeSuggestionsResponse,
    tags=["ai"],
)
async def suggest_next_node_route(
    body: SuggestNextNodeRequest,
    background: BackgroundTasks,
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),
) -> NextNodeSuggestionsResponse:
    """Return top-N schema-grounded next-node suggestions for an edge stub.

    Errors:

    * ``404`` — flow not found or provider name unknown.
    * ``409`` — ``AI_NOT_SET_UP``: the provider named cannot answer.
    * ``422`` — Pydantic validation (negative ``flow_id``, oversized
      ``intent``, ``max_suggestions`` out of range, etc.).
    * ``503`` — ``FEATURE_FLAG_AI`` is off (inherited from the parent router).

    Soft-failures (LLM timeout, parse error, hallucinated columns, cold
    upstream, all candidates filtered) become a ``200`` with
    ``degraded=true`` and a stable ``reason`` string — the frontend silently
    hides the popover when ``degraded`` is set. Every answer carries
    ``record_id``, its AI record, written once the answer has gone.
    """
    flow = _resolve_flow(body.flow_id, current_user.id)
    provider = resolve(db, current_user.id, provider=body.provider, model=body.model, surface=SURFACE)
    usage = record.Usage()
    kept = await asyncio.to_thread(kept_columns, db, flow, current_user.id)
    response = await suggest_next_node(
        flow,
        body.upstream_node_id,
        provider=provider,
        intent=body.intent,
        max_suggestions=body.max_suggestions,
        user_id=current_user.id,
        timeout=body.timeout,
        usage=usage,
        kept_columns=kept,
    )
    response.record_id = write_after(
        background,
        owner_id=current_user.id,
        kind="ghost",
        request={"intent": body.intent, "upstream_node_id": body.upstream_node_id},
        provider=provider,
        sent=record.Sent(
            level="structure",
            sources=[source(node_name(flow.get_node(body.upstream_node_id)), "node")],
            calls=["ghost"] * usage["calls"],
        ),
        usage=usage,
        failed=degraded(response.reason) if response.degraded else None,
        state={"suggestions": len(response.suggestions)},
        flow_id=body.flow_id,
    )
    return response


__all__ = ["router"]
