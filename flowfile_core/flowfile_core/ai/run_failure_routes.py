"""HTTP route for the "Fix with AI" run-failure surface.

Mounted under ``/ai`` from :mod:`flowfile_core.ai.routes`. Auth via
``Depends(get_current_active_user)``; the feature-flag gate covers
this through the parent ``ai_router``.

Like ``chat_routes``, this surface is read-only by construction —
``tools=None`` is passed to the provider's ``stream()`` so no
``tool_call_delta`` is ever emitted. The Assist surface ships text
only; the executor / diff layer owns the tool-driven apply path.

The single endpoint takes ``{flow_id, node_id, ...}``, looks up the
``FlowGraph`` via the existing ``flow_file_handler`` singleton,
builds a schema-grounded :class:`PromptContext` via
:func:`flowfile_core.ai.context.render_prompt_context` (surface
``"explain"``), then appends a structured ``## Failure`` block
carrying the error string + a "diagnose and suggest a fix"
instruction. The node reference in its system message holds one line
for every node type and the whole entry only for the node types of the
failed node and the nodes it reads from (``reference_for_flow``): the
explanation is about those. The composed ``[system, user]`` message pair is
streamed through the SSE primitives exactly so the wire format
matches ``/ai/chat/stream``.

The provider is :func:`flowfile_core.ai.call.resolve`'s (404 unknown, 409
``AI_NOT_SET_UP``) and the answer streams through
:func:`flowfile_core.ai.assist_stream.answer_stream`, which keeps one
``explain`` record per request. What the context carries follows
:mod:`flowfile_core.ai.data_rule`: data values only when the person's
``send_values`` and the server allow them, for the on-device model as
for any other, never a column the semantic model keeps from AI; the
error's text only then and while no column is kept back, else its
exception class.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterable
from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from flowfile_core import flow_file_handler
from flowfile_core.ai.assist_stream import answer_stream, flow_sent, record_request
from flowfile_core.ai.call import resolve
from flowfile_core.ai.context import render_prompt_context
from flowfile_core.ai.context.builder import CONTEXT_SAMPLE_ROWS
from flowfile_core.ai.data_rule import error_for_model, kept_columns, may_send_values, without_names
from flowfile_core.ai.place_record import node_name
from flowfile_core.ai.providers import LOCAL_PROVIDER_ID, Message
from flowfile_core.ai.streaming import make_streaming_response
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.database.connection import get_db

router = APIRouter()

SURFACE = "explain"
KIND = "explain"

SamplesMode = Literal["off", "regex"]


class ExplainRunFailureRequest(BaseModel):
    """Body for ``POST /ai/explain_run_failure``.

    ``error_message`` is optional — when omitted, the server reads the most
    recent matching ``NodeResult`` from ``flow.latest_run_info``. Allowing
    the client to override is what makes this useable when the user has
    edited the node since the last run (the cached error stays useful as
    a hint for the AI even though the settings have moved on).

    ``samples_mode`` defaults to ``"off"`` and the browser does not send
    it: where values may go (``send_values`` and the data rule) and the
    model is not the on-device one, the route sends the few sample rows a
    run left in memory whatever this field says.
    """

    flow_id: int
    node_id: int
    provider: str | None = Field(default=None, min_length=1)  # None → first configured, else on-device
    model: str | None = None
    error_message: str | None = None
    samples_mode: SamplesMode = "off"
    max_tokens: int | None = Field(default=None, gt=0)
    send_values: bool | None = None


def _resolve_error_message(flow, node_id: int, override: str | None) -> str:
    """Return the error string to surface to the LLM.

    Priority: client-supplied ``override`` first (so the frontend can
    pass a fresh string when a stale ``latest_run_info`` would mislead),
    then the latest matching failed ``NodeResult`` from the flow's last
    run. Returns an empty string if neither yields content; the route
    raises 422 in that case.
    """

    if override is not None and override.strip():
        return override.strip()

    run_info = getattr(flow, "latest_run_info", None)
    if run_info is None:
        return ""

    # Walk in reverse so the most recent matching failure wins when a
    # node has been retried within a single run.
    for result in reversed(run_info.node_step_result):
        if result.node_id == node_id and result.success is False and result.error:
            return str(result.error).strip()
    return ""


def _compose_failure_user_message(*, rendered_user: str, node_label: str, node_id: int, error_text: str) -> str:
    """Build the user-message body the LLM sees.

    Re-uses the deterministic ``ctx.user`` (subgraph + schemas +
    settings) verbatim so its prompt-cache hash stays stable, then
    appends a single ``## Failure`` block with the error string and a
    read-only Assist instruction.
    """

    return (
        f"{rendered_user}\n\n"
        f"## Failure\n\n"
        f"Node `{node_label}` (id `{node_id}`) failed during the most recent run "
        f"with this error:\n\n"
        f"```\n{error_text}\n```\n\n"
        "Explain what's wrong in plain language and suggest a concrete fix. "
        "Do not propose graph mutations — this is read-only assist; the user "
        "will apply any change manually."
    )


def failure_messages(
    flow: Any,
    node_id: int,
    provider_name: str,
    error_text: str,
    samples_mode: SamplesMode,
    *,
    send_values: bool = True,
    kept: Iterable[str] = frozenset(),
) -> tuple[str, list[Message]]:
    """The failed node's label and the ``[system, user]`` messages that ask the model to explain ``error_text``.

    The on-device provider gets its own prompt and a context shrunk to its window. ``send_values`` and ``kept`` are
    the data rule's: ``error_text``, which can quote cells, goes whole only when values may go and nothing is kept
    back (:func:`flowfile_core.ai.data_rule.error_for_model`); the defaults send what this route always sent.
    """
    label, messages, _ctx = _failure_context(
        flow, node_id, provider_name, error_text, samples_mode, send_values=send_values, kept=kept
    )
    return label, messages


def _failure_context(
    flow: Any,
    node_id: int,
    provider_name: str,
    error_text: str,
    samples_mode: SamplesMode,
    *,
    send_values: bool,
    kept: Iterable[str],
    user_id: int | None = None,
) -> tuple[str, list[Message], Any]:
    node = flow.get_node(node_id)
    local = provider_name == LOCAL_PROVIDER_ID
    kept = frozenset(kept)
    ctx = render_prompt_context(
        flow,
        [node_id],
        surface="explain",
        samples_mode=samples_mode,
        sample_rows=CONTEXT_SAMPLE_ROWS,
        # Local model: shrink verbose settings + cap columns to fit its window,
        # and take the on-device system prompt.
        compact_settings=local,
        max_columns_per_node=12 if local else None,
        local=local,
        send_values=send_values,
        kept_columns=kept,
        user_id=user_id,
        reference_for_flow=True,
    )
    label = getattr(node, "name", None) or getattr(node, "node_type", None) or f"node-{node_id}"
    user = _compose_failure_user_message(
        rendered_user=ctx.user,
        node_label=label,
        node_id=node_id,
        error_text=without_names(error_for_model(error_text, send_values, kept), kept),
    )
    return label, [Message(role="system", content=ctx.system), Message(role="user", content=user)], ctx


@router.post("/explain_run_failure", tags=["ai"])
async def explain_run_failure(
    body: ExplainRunFailureRequest,
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),
):
    """Stream an Assist-level explanation + suggested fix for a failed node.

    Errors before the stream opens:

    * ``404`` — provider name is not in :data:`PROVIDERS`.
    * ``409`` — ``AI_NOT_SET_UP``: nothing can answer.
    * ``422`` — flow not found, node not found, no recorded failure for
      the node, or Pydantic validation.
    * ``503`` — ``FEATURE_FLAG_AI`` is off (inherited from the parent
      router-level dependency).

    Once the stream opens, transient provider errors surface as
    ``event: error`` payloads and the response closes; the last event of
    an answer is ``done`` with the record's ``record_id``.
    """

    flow = flow_file_handler.get_flow(body.flow_id, current_user.id)
    if flow is None:
        raise HTTPException(status_code=422, detail=f"Flow {body.flow_id} not found")

    node = flow.get_node(body.node_id)
    if node is None:
        raise HTTPException(
            status_code=422,
            detail=f"Node {body.node_id} not found in flow {body.flow_id}",
        )

    error_text = _resolve_error_message(flow, body.node_id, body.error_message)
    if not error_text:
        raise HTTPException(
            status_code=422,
            detail=(
                f"No recorded failure for node {body.node_id} in flow {body.flow_id}. "
                "Run the flow first or pass error_message explicitly."
            ),
        )

    provider = resolve(db, current_user.id, provider=body.provider, model=body.model, surface=SURFACE)
    values = may_send_values(body.send_values, provider)
    kept = await asyncio.to_thread(kept_columns, db, flow, current_user.id)
    samples_mode = "regex" if values and provider.name != LOCAL_PROVIDER_ID else body.samples_mode
    _label, messages, ctx = await asyncio.to_thread(
        _failure_context,
        flow,
        body.node_id,
        provider.name,
        error_text,
        samples_mode,
        send_values=values,
        kept=kept,
        user_id=current_user.id,
    )
    opened = record_request(
        db,
        current_user.id,
        kind=KIND,
        request={"action": "explain_run_failure", "flow_id": body.flow_id, "node_id": body.node_id},
        provider=provider,
        flow_id=body.flow_id,
    )
    sent = flow_sent(ctx, name=node_name(node), kind="node", values=values, kept=kept)
    if error_for_model(error_text, values, kept) == error_text:
        sent.sources[0]["error"] = True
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


__all__ = ["failure_messages", "router"]
