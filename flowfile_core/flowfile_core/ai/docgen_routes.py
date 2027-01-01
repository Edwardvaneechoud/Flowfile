"""HTTP route for the "Generate documentation" surface.

Mounted under ``/ai`` from :mod:`flowfile_core.ai.routes`. Auth via
``Depends(get_current_active_user)``; the feature-flag gate covers
this through the parent ``ai_router``.

Like ``chat_routes`` and ``run_failure_routes``, this surface is
read-only by construction — ``tools=None`` is passed to the
provider's ``stream()`` so no ``tool_call_delta`` is ever emitted.
The route streams an Assist-level markdown document describing
every node in the flow.

The single endpoint takes ``{flow_id, ...}``, looks up the
``FlowGraph`` via the existing ``flow_file_handler`` singleton,
pins **all** ``flow.nodes`` ids into
:func:`flowfile_core.ai.context.render_prompt_context` (surface
``"docgen"``), then appends a structured ``## Documentation
request`` block to ``ctx.user`` carrying the flow-name title hint,
the markdown shape contract, and a "do not propose graph mutations
— read-only assist" instruction. The composed ``[system, user]``
message pair is streamed through the SSE primitives exactly so the
wire format matches ``/ai/chat/stream`` and
``/ai/explain_run_failure``.

The provider is :func:`flowfile_core.ai.call.resolve`'s (404 unknown, 409
``AI_NOT_SET_UP``) and the answer streams through
:func:`flowfile_core.ai.assist_stream.answer_stream`, which keeps one
``docgen`` record per request. What the context carries follows
:mod:`flowfile_core.ai.data_rule`, like the other assist routes.
"""

from __future__ import annotations

import asyncio
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from flowfile_core import flow_file_handler
from flowfile_core.ai.assist_stream import answer_stream, flow_sent, record_request
from flowfile_core.ai.call import resolve
from flowfile_core.ai.context import render_prompt_context
from flowfile_core.ai.data_rule import kept_columns, may_send_values
from flowfile_core.ai.providers import LOCAL_PROVIDER_ID, Message
from flowfile_core.ai.streaming import make_streaming_response
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.database.connection import get_db

router = APIRouter()

SURFACE = "docgen"
KIND = "docgen"


SamplesMode = Literal["off", "regex"]


class GenerateDocumentationRequest(BaseModel):
    """Body for ``POST /ai/generate_documentation``.

    ``samples_mode`` defaults to ``"off"``. The frontend doesn't
    expose a UI toggle today; a per-flow safety config workstream
    will surface it.
    """

    flow_id: int
    provider: str | None = Field(default=None, min_length=1)  # None → first configured, else on-device
    model: str | None = None
    samples_mode: SamplesMode = "off"
    max_tokens: int | None = Field(default=None, gt=0)
    send_values: bool | None = None


def _resolve_flow_name(flow, flow_id: int) -> str:
    """Return the flow name the LLM should use as the markdown title.

    Falls back to ``f"flow-{flow_id}"`` when ``flow_settings.name`` is
    missing or empty (e.g. an unsaved flow).
    """
    settings = getattr(flow, "flow_settings", None)
    name = getattr(settings, "name", None) if settings is not None else None
    if isinstance(name, str) and name.strip():
        return name.strip()
    return f"flow-{flow_id}"


def _compose_documentation_user_message(*, rendered_user: str, flow_name: str) -> str:
    """Build the user-message body the LLM sees.

    Re-uses the deterministic ``ctx.user`` (subgraph + schemas +
    settings) verbatim so its prompt-cache hash stays stable, then
    appends a structured ``## Documentation request`` block with the
    flow-name hint and the markdown shape contract.
    """

    return (
        f"{rendered_user}\n\n"
        "## Documentation request\n\n"
        f"Flow name: `{flow_name}`\n\n"
        "Generate concise markdown documentation for this flow. Use this structure:\n\n"
        f"1. Top-level title: `# Flow: {flow_name}`.\n"
        "2. One-paragraph **Overview** describing what the flow does end-to-end, "
        "inferred from the node settings + lineage above.\n"
        "3. **Nodes** section. For each node in the subgraph, in topological order:\n"
        "   - `## {node.name} (id={node.id}, type={node.node_type})`\n"
        "   - one short paragraph: purpose / what it does.\n"
        "   - `**Key settings:**` bulleted list of the most relevant `settings` "
        "fields (skip empty / default / verbose ones).\n"
        "   - `**Input columns:**` bulleted list (only if upstream schema is known).\n"
        "   - `**Output columns:**` bulleted list of `schema_columns`. If "
        '`schema_status` is `unknown`, write "schema unknown — node has not '
        'been run".\n'
        "4. **Lineage** section: one paragraph tracing how data flows from the "
        "source nodes to the sinks, naming the nodes by id.\n\n"
        "Rules:\n"
        "- Cite only column names that appear in the schemas above.\n"
        "- Do not invent columns, settings keys, or node types.\n"
        "- Do not propose graph mutations — this is read-only assist.\n"
        "- Output the markdown body only. Do not wrap in code fences.\n"
    )


@router.post("/generate_documentation", tags=["ai"])
async def generate_documentation(
    body: GenerateDocumentationRequest,
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),
):
    """Stream an Assist-level markdown document describing the whole flow.

    Errors before the stream opens:

    * ``404`` — provider name is not in :data:`PROVIDERS`.
    * ``409`` — ``AI_NOT_SET_UP``: nothing can answer.
    * ``422`` — flow not found, flow has no nodes, or Pydantic validation.
    * ``503`` — ``FEATURE_FLAG_AI`` is off (inherited from the parent
      router-level dependency).

    Once the stream opens, transient provider errors surface as
    ``event: error`` payloads and the response closes; the last event of
    an answer is ``done`` with the record's ``record_id``.
    """

    flow = flow_file_handler.get_flow(body.flow_id, current_user.id)
    if flow is None:
        raise HTTPException(status_code=422, detail=f"Flow {body.flow_id} not found")

    pinned_node_ids = [node.node_id for node in flow.nodes]
    if not pinned_node_ids:
        raise HTTPException(
            status_code=422,
            detail=f"Flow {body.flow_id} has no nodes",
        )

    provider = resolve(db, current_user.id, provider=body.provider, model=body.model, surface=SURFACE)
    local = provider.name == LOCAL_PROVIDER_ID
    values = may_send_values(body.send_values, provider)
    kept = await asyncio.to_thread(kept_columns, db, flow, current_user.id)
    ctx = render_prompt_context(
        flow,
        pinned_node_ids,
        surface="docgen",
        samples_mode=body.samples_mode,
        # Local model: shrink verbose settings + cap columns to fit its window,
        # and take the on-device system prompt.
        compact_settings=local,
        max_columns_per_node=12 if local else None,
        local=local,
        send_values=values,
        kept_columns=kept,
        whole_lists=True,
    )

    flow_name = _resolve_flow_name(flow, body.flow_id)
    user_text = _compose_documentation_user_message(
        rendered_user=ctx.user,
        flow_name=flow_name,
    )
    messages = [
        Message(role="system", content=ctx.system),
        Message(role="user", content=user_text),
    ]
    opened = record_request(
        db,
        current_user.id,
        kind=KIND,
        request={"flow_id": body.flow_id},
        provider=provider,
        flow_id=body.flow_id,
    )
    sent = flow_sent(ctx, name=flow_name, kind="flow", values=values, kept=kept)
    return make_streaming_response(
        answer_stream(
            provider,
            messages,
            kind=KIND,
            surface=SURFACE,
            user_id=current_user.id,
            max_tokens=body.max_tokens,
            opened=opened,
            sent=sent,
        )
    )


__all__ = ["router"]
