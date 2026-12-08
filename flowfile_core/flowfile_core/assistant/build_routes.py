"""``/ai/assistant``: the assistant's routes that stage a change, behind ``FEATURE_FLAG_AI`` (503 when off) and
answering 404 where sharing is on, for a signed-in person. No trailing slashes, and never a 401 of their own.

``POST /fix_run`` explains why a flow's last run failed and answers the body that starts the staged agent on the
failing node (``POST /ai/agent/start``), whose run ends in the diff preview. ``POST /paste_flow`` turns a pasted query
or script into a change staged on the open flow or on a new draft, for the diff preview. Nothing is applied here.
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
from flowfile_core.assistant import fix_run, paste_flow, tasks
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


class PasteIn(BaseModel):
    """A pasted query or script (SQL, Polars or pandas); ``flow_id`` names the open flow to stage the change on, else
    a new draft holds it."""

    text: str = Field(min_length=1, max_length=paste_flow.MAX_CHARS)
    flow_id: int | None = None
    provider: str = Field(min_length=1)
    model: str | None = None


def _new_draft(user_id: int) -> Any:
    """An empty unregistered draft in the caller's session, as an answer's flow is opened."""
    flow_id = flow_file_handler.add_flow(user_id=user_id, persist=False)
    flow = flow_file_handler.get_flow(flow_id, user_id)
    flow._owner_user_id = user_id
    return flow


def _prepare_paste(user: Any, body: PasteIn) -> tuple[int, str, Any, Any]:
    """The provider and the flow checked and the task written on one session closed before the call; a new draft
    when the body names no flow."""
    if not is_resolvable_provider(body.provider):
        raise HTTPException(
            status_code=404, detail=f"Unknown provider {body.provider!r}; supported: {resolvable_provider_names()}"
        )
    flow = None
    if body.flow_id is not None:
        flow = flow_file_handler.get_flow(body.flow_id, user.id)
        if flow is None:
            raise HTTPException(status_code=404, detail="Flow not found")
    with get_db_context() as db:
        try:
            provider = get_configured_provider(db, user.id, body.provider, surface=paste_flow.SURFACE, model=body.model)
        except ProviderNotConfiguredError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except UnknownProviderError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        request = {
            "question": paste_flow.question(body.text),
            "paste": body.text,
            "flow_id": body.flow_id,
            "provider": body.provider,
            "model": body.model,
        }
        task = tasks.create(
            db,
            owner_id=user.id,
            kind=paste_flow.KIND,
            request=request,
            provider=provider.name,
            model=getattr(provider, "model", None),
        )
        task_id, task_uuid = task.id, task.task_uuid
    return task_id, task_uuid, provider, flow if flow is not None else _new_draft(user.id)


@router.post("/paste_flow")
async def paste_flow_route(body: PasteIn, current_user=Depends(get_current_active_user)) -> dict[str, Any]:
    """Turn the paste into a staged change and answer ``{task, flow_id, new_flow, diff, not_translated, code}``.

    ``diff`` is the change for the diff preview, ``None`` when nothing could be staged (the task says why);
    ``flow_id`` is the flow it is staged on, a new unregistered draft when the body named none, which is closed again
    when nothing was staged; ``not_translated`` lists in plain words what did not become a node of its own.

    404 unknown provider or flow · 409 provider not configured · 422 an empty or too long paste · 503 AI off ·
    404 where sharing is on.
    """
    task_id, task_uuid, provider, flow = await asyncio.to_thread(_prepare_paste, current_user, body)
    new_flow = body.flow_id is None
    try:
        staged = await paste_flow.run(task_id, provider, body.text, flow=flow, user_id=current_user.id)
    except Exception as exc:
        await asyncio.to_thread(tasks.fail, task_id, "internal", type(exc).__name__)
        if new_flow:
            await asyncio.to_thread(flow_file_handler.delete_flow, flow.flow_id, current_user.id)
        raise
    if new_flow and staged.built is None:
        await asyncio.to_thread(flow_file_handler.delete_flow, flow.flow_id, current_user.id)
    return {
        "task": await asyncio.to_thread(tasks.read, current_user.id, task_uuid),
        "flow_id": flow.flow_id if staged.built is not None else None,
        "new_flow": new_flow,
        "diff": staged.built["diff_payload"] if staged.built is not None else None,
        "not_translated": staged.not_translated,
        "code": staged.code,
    }
