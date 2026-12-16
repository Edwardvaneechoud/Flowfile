"""Provider-agnostic whole-flow generation (``POST /ai/generate``).

The "Simple build" + "one-shot" surfaces: the model emits a whole
``{nodes, edges}`` flow in one response, which we register as a
:class:`~flowfile_core.ai.diff.GraphDiff` for the frontend's "Add to canvas"
button. Works for ANY resolvable provider (local or cloud) via
:func:`~flowfile_core.ai.call.resolve`; the local model boots lazily inside
``LocalProvider.stream``/``chat`` on first use.

``mode``:
  * ``"simple"`` — build the diff directly, no validation until apply (cheap;
    good for small local models).
  * ``"one_shot"`` — validate each node through the executor (schema
    prediction + dry-run); for bigger models.
  * ``"code"`` — the model writes FlowFrame code; the notebook's exec-free
    interpreter turns it into nodes (``local_model/code_build.py``). The
    chat drawer's default. Stays JWT-only in every mode: the pre-scan refuses
    every call that could reach a stored resource, so none of the grant-less
    catalog lookups behind ``require_notebook_sync`` can happen here.

Mounted under ``/ai`` from :mod:`flowfile_core.ai.routes`; the feature-flag
gate + auth apply via the parent router.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from flowfile_core import flow_file_handler
from flowfile_core.ai import record
from flowfile_core.ai.call import ModelUnavailable, resolve
from flowfile_core.ai.data_rule import kept_columns, may_send_values
from flowfile_core.ai.local_model import code_build, manager, oneshot
from flowfile_core.ai.place_record import close_record, fail_record, open_record, source, staged_steps
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.database.connection import get_db

logger = logging.getLogger(__name__)

router = APIRouter()

# Generation surface uses the local-model-tuned budget; cloud providers ignore
# the per-surface model routing here and use the credential default.
SURFACE = "local_oneshot"


class GenerateFlowRequest(BaseModel):
    """Body for ``POST /ai/generate``."""

    flow_id: int = Field(ge=0)
    user_request: str = Field(min_length=1)
    provider: str | None = Field(default=None, min_length=1)
    model: str | None = None
    mode: Literal["simple", "one_shot", "code"] = "simple"
    max_tokens: int | None = Field(default=None, gt=0)
    send_values: bool | None = None


def _sent(flow, canvas_sent: bool, mode: str, usage: record.Usage) -> record.Sent:
    """What a build sent: the canvas as code, settings as they are, when code mode sent it; else only the request."""
    name = flow.flow_settings.name or f"Flow {flow.flow_id}"
    return record.Sent(
        level="values" if canvas_sent else "nothing",
        sources=[{**source(name, "flow"), "open": True}] if canvas_sent else [],
        calls=[mode] * usage["calls"],
    )


@router.post("/generate", tags=["ai"])
async def generate_flow_route(
    body: GenerateFlowRequest,
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),
) -> dict:
    """Generate a whole flow from one prompt and register it as a GraphDiff.

    Returns ``{diff_id, op_count, created, warnings, rationale, diff_payload}``;
    the frontend's "Add to canvas" applies it via the existing diff-accept
    route. When the model answered instead of building (the request was a
    question), ``answer`` carries its reply and ``diff_id`` is ``None``.
    In ``code`` mode ``code`` carries the accepted FlowFrame script.
    Writer / sink nodes are never created — the user attaches the
    destination after inserting. ``record_id`` names the request's AI
    record, which holds the staged change's ``diff_id``, and ``sent`` is
    what it says was sent (``record.Sent``).

    Errors: 404 unknown provider · 409 ``AI_NOT_SET_UP`` / local model
    not installed · 422 flow not found (not open in the caller's session; the
    code mode reads the whole flow) / unparseable model output (a string
    detail), or in ``code`` mode a script that still fails after its repair
    round (detail ``{message, line, kind: "code", code}``) · 503 AI off, the
    local server failed to boot or the model gave no answer.
    """
    flow = flow_file_handler.get_flow(body.flow_id, current_user.id)
    if flow is None:
        raise HTTPException(status_code=422, detail=f"Flow {body.flow_id} not found")

    provider = resolve(db, current_user.id, provider=body.provider, model=body.model, surface=SURFACE)
    values = may_send_values(body.send_values, provider)
    kept = await asyncio.to_thread(kept_columns, db, flow) if body.mode == "code" else frozenset()

    request = {"user_request": body.user_request, "mode": body.mode, "send_values": body.send_values}
    opened = await asyncio.to_thread(
        open_record,
        owner_id=current_user.id,
        kind="simple_build",
        request=request,
        provider=provider,
        flow_id=body.flow_id,
        flow=flow,
    )
    usage = record.Usage()
    try:
        result = await oneshot.generate_flow(
            provider=provider,
            flow=flow,
            flow_id=body.flow_id,
            user_id=current_user.id,
            user_request=body.user_request,
            max_tokens=body.max_tokens,
            mode=body.mode,
            usage=usage,
            values=values,
            kept=kept,
        )
    except code_build.CodeBuildError as exc:
        await asyncio.to_thread(fail_record, opened, "code", exc.message)
        raise HTTPException(
            status_code=422,
            detail={"message": exc.message, "line": exc.line, "kind": "code", "code": exc.code},
        ) from exc
    except oneshot.OneShotError as exc:
        await asyncio.to_thread(fail_record, opened, "unreadable", str(exc))
        raise HTTPException(status_code=422, detail=f"Could not generate a flow: {exc}") from exc
    except ModelUnavailable as exc:
        await asyncio.to_thread(fail_record, opened, exc.reason, str(exc))
        cause = exc.__cause__
        if isinstance(cause, manager.LocalModelNotInstalled):
            raise HTTPException(status_code=409, detail=str(cause)) from exc
        raise HTTPException(
            status_code=503, detail=str(cause) if isinstance(cause, manager.LocalModelError) else str(exc)
        ) from exc
    except Exception as exc:
        await asyncio.to_thread(fail_record, opened, "error", type(exc).__name__)
        raise
    diff_id = result.get("diff_id")
    sent = _sent(flow, bool(result.pop("canvas_sent", False)), body.mode, usage).for_provider(provider)
    state = {"mode": body.mode, "op_count": result.get("op_count", 0)}
    if diff_id and (steps := staged_steps(result.get("diff_payload"))) is not None:
        state["steps"] = steps
    await asyncio.to_thread(
        close_record,
        opened,
        outcome="proposed" if diff_id else "answered",
        sent=sent,
        usage=usage,
        state=state,
        diff_id=diff_id,
    )
    return {**result, "record_id": opened.uuid if opened is not None else None, "sent": sent.as_dict()}


__all__ = ["router"]
