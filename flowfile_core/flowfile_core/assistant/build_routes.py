"""``/ai/assistant``: the assistant's routes that stage a change, behind ``FEATURE_FLAG_AI`` (503 when off),
for a signed-in person, in every mode. No trailing slashes, and never a 401 of their own.

``POST /fix_run`` explains why a flow's last run failed and answers the body that starts the staged agent on the
failing node (``POST /ai/agent/start``), whose run ends in the diff preview. ``POST /paste_flow`` turns a pasted query
or script into a change staged on the open flow or on a new draft, for the diff preview. Nothing is applied here.
The provider is ``call.resolve``'s, with its 404 and 409 ``AI_NOT_SET_UP``.
"""

from __future__ import annotations

import asyncio
from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from flowfile_core import flow_file_handler
from flowfile_core.ai import place_record
from flowfile_core.ai.call import resolve
from flowfile_core.ai.feature_flag import require_ai_enabled
from flowfile_core.ai.memory import ChatTurn
from flowfile_core.ai.policy import require_ai_allowed
from flowfile_core.assistant import fix_run, paste_flow, tasks
from flowfile_core.assistant.routes import TaskOut, _new_draft
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.database.connection import get_db_context

router = APIRouter(dependencies=[Depends(require_ai_enabled), Depends(require_ai_allowed)])


class FixRunIn(BaseModel):
    """A flow whose last run failed; ``node_id`` picks one failed node, else the first that failed. ``send_values`` is
    the person's data switch: without it the error's text, which can quote values, is not sent. ``history``: the chat's
    settled turns before the request, oldest first, never kept with the task; ``files``: the absolute paths attached in
    the chat, one that is no file the person may read left out."""

    flow_id: int
    node_id: int | None = None
    send_values: bool | None = None
    provider: str | None = Field(default=None, min_length=1)
    model: str | None = None
    history: list[ChatTurn] = Field(default_factory=list)
    files: list[str] = Field(default_factory=list)


class FixRunOut(BaseModel):
    """The explained task, and the staged agent's start body (``None`` when the model could not explain it), which
    carries the request's ``history``."""

    task: TaskOut
    agent: dict[str, Any] | None = None


def _prepare(user: Any, body: FixRunIn) -> tuple[tasks.Opened, str, Any, fix_run.Failure]:
    """The flow, its failure and the provider checked, and the task written, on sessions closed before the call."""
    flow = flow_file_handler.get_flow(body.flow_id, user.id)
    if flow is None:
        raise HTTPException(status_code=404, detail="Flow not found")
    node_id = fix_run.failed_node(flow, body.node_id)
    if node_id is None:
        raise HTTPException(status_code=409, detail="The last run of this flow has no failed node to explain.")
    with get_db_context() as db:
        provider = resolve(db, user.id, provider=body.provider, model=body.model, surface=fix_run.SURFACE)
    failure = fix_run.prepare(
        flow, node_id, provider.name, send_values=body.send_values, user_id=user.id,
        history=body.history, files=body.files,
    )  # fmt: skip
    with get_db_context() as db:
        request = {
            "question": f"Why did {failure.label} fail, and what fixes it?",
            "flow_id": body.flow_id,
            "flow_name": place_record.flow_name(flow),
            "node_id": node_id,
            "send_values": body.send_values,
            "provider": body.provider,
            "model": body.model,
            **({"files": body.files} if body.files else {}),
        }
        task = tasks.create_for(db, owner_id=user.id, kind=fix_run.KIND, request=request, provider=provider)
        return tasks.opened(task), task.task_uuid, provider, failure


@router.post("/fix_run", response_model=FixRunOut)
async def fix_run_route(body: FixRunIn, current_user=Depends(get_current_active_user)) -> dict[str, Any]:
    """Explain the failed run and answer ``{task, agent}``: ``agent`` is the staged agent's start body, ``None`` when
    the model could not explain it.

    404 unknown provider or flow · 409 no failed node in the last run, or ``AI_NOT_SET_UP`` · 503 AI off.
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
    a new draft holds it. ``send_values`` is the person's data switch, kept with the request: a paste sends only the
    pasted text, whatever it says."""

    text: str = Field(min_length=1, max_length=paste_flow.MAX_CHARS)
    flow_id: int | None = None
    send_values: bool | None = None
    provider: str | None = Field(default=None, min_length=1)
    model: str | None = None


class PasteOut(BaseModel):
    """The paste's task and the change staged from it, for the diff preview."""

    task: TaskOut
    flow_id: int | None = None
    new_flow: bool
    diff: dict[str, Any] | None = None
    not_translated: list[str] = Field(default_factory=list)
    code: str | None = None


def _prepare_paste(user: Any, body: PasteIn) -> tuple[tasks.Opened, str, Any, Any]:
    """The provider and the flow checked and the task written on one session closed before the call; a new draft
    when the body names no flow."""
    flow = None
    if body.flow_id is not None:
        flow = flow_file_handler.get_flow(body.flow_id, user.id)
        if flow is None:
            raise HTTPException(status_code=404, detail="Flow not found")
    with get_db_context() as db:
        provider = resolve(db, user.id, provider=body.provider, model=body.model, surface=paste_flow.SURFACE)
    request = {
        "question": paste_flow.question(body.text),
        "paste": body.text,
        "flow_id": body.flow_id,
        "send_values": body.send_values,
        "provider": body.provider,
        "model": body.model,
    }
    # The draft comes first, so a draft that cannot be made leaves no task queued.
    target = flow if flow is not None else _new_draft(user.id)
    try:
        with get_db_context() as db:
            task = tasks.create_for(db, owner_id=user.id, kind=paste_flow.KIND, request=request, provider=provider)
            task_id, task_uuid = tasks.opened(task), task.task_uuid
    except Exception:
        if flow is None:
            flow_file_handler.delete_flow(target.flow_id, user.id)
        raise
    return task_id, task_uuid, provider, target


@router.post("/paste_flow", response_model=PasteOut)
async def paste_flow_route(body: PasteIn, current_user=Depends(get_current_active_user)) -> dict[str, Any]:
    """Turn the paste into a staged change and answer ``{task, flow_id, new_flow, diff, not_translated, code}``.

    ``diff`` is the change for the diff preview, ``None`` when nothing could be staged (the task says why);
    ``flow_id`` is the flow it is staged on, a new unregistered draft when the body named none, which is closed again
    when nothing was staged; ``not_translated`` lists in plain words what did not become a node of its own.

    404 unknown provider or flow · 409 ``AI_NOT_SET_UP`` · 422 an empty or too long paste · 503 AI off.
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
