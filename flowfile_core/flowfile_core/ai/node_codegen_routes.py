"""``POST /ai/generate_node_code`` — natural language → node code snippet.

Mounted under ``/ai``; auth + feature-flag gating come from the parent router.
Non-streaming JSON. This is the thin route surface: it resolves the
``FlowGraph`` + node, checks the node is code-bearing, resolves a provider,
and delegates the work to :mod:`flowfile_core.ai.node_codegen`.

Provider resolution is :func:`flowfile_core.ai.call.resolve` with the
``"explain"`` model preset.
"""

from __future__ import annotations

import asyncio

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from flowfile_core import flow_file_handler
from flowfile_core.ai import record
from flowfile_core.ai.call import resolve
from flowfile_core.ai.data_rule import kept_columns, may_send_values
from flowfile_core.ai.node_codegen import (
    CODE_BEARING_NODE_TYPES,
    DEFAULT_TIMEOUT_SECONDS,
    MAX_PROMPT_LEN,
    NodeCodeGenerationResponse,
    generate_node_code,
)
from flowfile_core.ai.place_record import degraded, node_name, source, write_after
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.database.connection import get_db

router = APIRouter()


class GenerateNodeCodeRequest(BaseModel):
    """Body for ``POST /ai/generate_node_code``.

    ``provider`` is optional — ``None`` resolves to the first configured
    provider, else the on-device model.
    """

    flow_id: int
    node_id: int
    prompt: str = Field(min_length=1, max_length=MAX_PROMPT_LEN)
    provider: str | None = Field(default=None, min_length=1)
    model: str | None = None
    send_values: bool | None = None
    timeout: float = Field(default=DEFAULT_TIMEOUT_SECONDS, gt=0.0, le=60.0)


@router.post("/generate_node_code", response_model=NodeCodeGenerationResponse, tags=["ai"])
async def generate_node_code_route(
    body: GenerateNodeCodeRequest,
    background: BackgroundTasks,
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),
) -> NodeCodeGenerationResponse:
    """404 unknown provider · 409 ``AI_NOT_SET_UP`` · 422 bad flow/node/non-code-bearing
    · 503 AI off. Soft failures (timeout, parse error, declined) return 200 + degraded. ``record_id`` names the AI
    record, written once the answer has gone."""
    flow = flow_file_handler.get_flow(body.flow_id, current_user.id)
    if flow is None:
        raise HTTPException(status_code=422, detail=f"Flow {body.flow_id} not found")

    node = flow.get_node(body.node_id)
    if node is None:
        raise HTTPException(
            status_code=422,
            detail=f"Node {body.node_id} not found in flow {body.flow_id}",
        )

    node_type = getattr(node, "node_type", None) or ""
    if node_type not in CODE_BEARING_NODE_TYPES:
        allowed = ", ".join(sorted(CODE_BEARING_NODE_TYPES))
        raise HTTPException(
            status_code=422,
            detail=(
                f"Code generation requires a code-bearing node (one of: {allowed}); "
                f"node {node_type!r} is not code-bearing."
            ),
        )

    provider = resolve(db, current_user.id, provider=body.provider, model=body.model, surface="explain")

    usage = record.Usage()
    send_values = may_send_values(body.send_values, provider)
    kept = await asyncio.to_thread(kept_columns, db, flow, current_user.id)
    response = await generate_node_code(
        flow=flow,
        node_id=body.node_id,
        node_type=node_type,
        prompt=body.prompt,
        provider=provider,
        user_id=current_user.id,
        timeout=body.timeout,
        usage=usage,
        send_values=send_values,
        kept_columns=kept,
    )
    response.record_id = write_after(
        background,
        owner_id=current_user.id,
        kind="node_code",
        request={"prompt": body.prompt, "node_id": body.node_id, "send_values": body.send_values},
        provider=provider,
        sent=record.Sent(
            level="values" if send_values else "structure",
            sources=[source(node_name(node), "node")],
            calls=["node_code"] * usage["calls"],
        ),
        usage=usage,
        failed=degraded(response.reason) if response.degraded else None,
        state={"node_type": node_type},
        flow_id=body.flow_id,
    )
    return response


__all__ = ["router", "GenerateNodeCodeRequest"]
