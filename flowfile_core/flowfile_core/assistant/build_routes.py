"""``/ai/assistant``: the assistant's routes that stage a change, behind ``FEATURE_FLAG_AI`` (503 when off) and
answering 404 where sharing is on, for a signed-in person. No trailing slashes, and never a 401 of their own.

``POST /fix_run`` explains why a flow's last run failed and answers the body that starts the staged agent on the
failing node (``POST /ai/agent/start``), whose run ends in the diff preview. Nothing is applied here.
"""

from __future__ import annotations

import asyncio
from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from flowfile_core import flow_file_handler
from flowfile_core.ai.byok import ProviderNotConfiguredError, get_configured_provider
from flowfile_core.ai.feature_flag import require_ai_enabled
from flowfile_core.ai.providers import UnknownProviderError, is_resolvable_provider, resolvable_provider_names
from flowfile_core.assistant import fix_run, tasks
from flowfile_core.assistant.routes import _desktop_only
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.database.connection import get_db_context

router = APIRouter(dependencies=[Depends(require_ai_enabled), Depends(_desktop_only)])


class FixRunIn(BaseModel):
    """A flow whose last run failed; ``node_id`` picks one failed node, else the first that failed."""

    flow_id: int
    node_id: int | None = None
    provider: str = Field(min_length=1)
    model: str | None = None


def _prepare(user: Any, body: FixRunIn) -> tuple[int, str, Any, fix_run.Failure]:
    """The flow, its failure and the provider checked, and the task written, on one session closed before the call."""
    if not is_resolvable_provider(body.provider):
        raise HTTPException(
            status_code=404, detail=f"Unknown provider {body.provider!r}; supported: {resolvable_provider_names()}"
        )
    flow = flow_file_handler.get_flow(body.flow_id, user.id)
    if flow is None:
        raise HTTPException(status_code=404, detail="Flow not found")
    node_id = fix_run.failed_node(flow, body.node_id)
    if node_id is None:
        raise HTTPException(status_code=409, detail="The last run of this flow has no failed node to explain.")
    failure = fix_run.prepare(flow, node_id, body.provider)
    with get_db_context() as db:
        try:
            provider = get_configured_provider(db, user.id, body.provider, surface=fix_run.SURFACE, model=body.model)
        except ProviderNotConfiguredError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except UnknownProviderError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        request = {
            "question": f"Why did {failure.label} fail, and what fixes it?",
            "flow_id": body.flow_id,
            "node_id": node_id,
            "provider": body.provider,
            "model": body.model,
        }
        task = tasks.create(
            db,
            owner_id=user.id,
            kind=fix_run.KIND,
            request=request,
            provider=provider.name,
            model=getattr(provider, "model", None),
        )
        return task.id, task.task_uuid, provider, failure


@router.post("/fix_run")
async def fix_run_route(body: FixRunIn, current_user=Depends(get_current_active_user)) -> dict[str, Any]:
    """Explain the failed run and answer ``{task, agent}``: ``agent`` is the staged agent's start body, ``None`` when
    the model could not explain it.

    404 unknown provider or flow · 409 no failed node in the last run, or provider not configured · 503 AI off ·
    404 where sharing is on.
    """
    task_id, task_uuid, provider, failure = await asyncio.to_thread(_prepare, current_user, body)
    try:
        agent = await fix_run.explain(task_id, failure, provider, current_user.id)
    except Exception as exc:
        await asyncio.to_thread(tasks.fail, task_id, "internal", type(exc).__name__)
        raise
    return {"task": await asyncio.to_thread(tasks.read, current_user.id, task_uuid), "agent": agent}
