"""``/ai/assistant``: the assistant's routes, behind ``FEATURE_FLAG_AI`` (503 when off) and answering 404 where
sharing is on, for a signed-in person. No trailing slashes, and never a 401 of their own.

``POST /ask`` checks the sources and the provider on one database session in a thread, writes the task and answers its
id at once; the ask runs after the response (:func:`ask.run_task`) and ``GET /tasks/{id}`` reads it back. With
``follows`` it changes the caller's earlier answer (:func:`ask.earlier`). ``GET /tasks``
lists the caller's own. The flow behind an answer opens as an unregistered draft (``POST /tasks/{id}/open``) and runs
again with no model call (``POST /tasks/{id}/rerun``); ``POST /tasks/{id}/verdict`` keeps the person's verdict.
``POST /profile`` starts a profile of one file or table the same way (:func:`profile.run_task`).
"""

from __future__ import annotations

import asyncio
import os
from typing import Annotated, Any

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException
from pydantic import BaseModel, Field, field_validator

from flowfile_core import flow_file_handler
from flowfile_core.ai.byok import ProviderNotConfiguredError, get_configured_provider
from flowfile_core.ai.chart_routes import _readable_table
from flowfile_core.ai.feature_flag import require_ai_enabled
from flowfile_core.ai.providers import UnknownProviderError, is_resolvable_provider, resolvable_provider_names
from flowfile_core.assistant import ask, contract, profile, tasks
from flowfile_core.auth import sharing
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.database.connection import get_db_context
from flowfile_core.fileExplorer.workspace import checked_data_path
from flowfile_core.flowfile.manage.io_flowfile import (
    _flowfile_data_to_flow_information,
    populate_graph_from_flow_information,
)
from flowfile_core.schemas import schemas


def _desktop_only() -> None:
    """Every assistant route answers 404 where sharing is on, read per request."""
    if sharing.sharing_enabled():
        raise HTTPException(status_code=404, detail="Not Found")


router = APIRouter(dependencies=[Depends(require_ai_enabled), Depends(_desktop_only)])


class AskIn(BaseModel):
    """A question over files and catalog tables. ``send_values`` is the person's switch for sample rows; the
    server's ``send_data_allowed`` can still withhold them. ``follows`` names the caller's earlier answer this question
    changes."""

    question: str = Field(min_length=1, max_length=2000)
    files: list[str] = Field(default_factory=list)
    table_ids: list[Annotated[int, Field(ge=1)]] = Field(default_factory=list)
    send_values: bool = True
    provider: str = Field(min_length=1)
    model: str | None = None
    follows: str | None = Field(default=None, min_length=1, max_length=64)


def _followed(user_id: int, task_uuid: str) -> ask.Earlier:
    """The caller's finished answer a follow-up changes; 404 another person's or none, 422 not an answer, 409 not
    finished."""
    found = tasks.followed(user_id, task_uuid)
    if found is None:
        raise HTTPException(status_code=404, detail="The answer this question follows was not found.")
    if found.kind != "ask":
        raise HTTPException(status_code=422, detail="Only an answer to a question can be followed up.")
    if found.status != "done":
        raise HTTPException(status_code=409, detail="The answer this question follows is not finished yet.")
    return ask.earlier(found)


def _checked_file(path: str, user_id: int) -> str:
    checked = checked_data_path(path, user_id)
    if not os.path.isfile(checked) or not checked.lower().endswith(ask.FILE_SUFFIXES):
        raise HTTPException(status_code=422, detail=f"{path} is not a CSV, Excel or Parquet file.")
    return checked


def _known_provider(name: str) -> None:
    if not is_resolvable_provider(name):
        detail = f"Unknown provider {name!r}; supported: {resolvable_provider_names()}"
        raise HTTPException(status_code=404, detail=detail)


def _configured_provider(db: Any, user_id: int, name: str, model: str | None, *, surface: str) -> Any:
    """The named provider as configured for the caller on ``surface``; 409 not configured, 404 unknown."""
    try:
        return get_configured_provider(db, user_id, name, surface=surface, model=model)
    except ProviderNotConfiguredError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except UnknownProviderError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


def _table_source(db: Any, user: Any, table_id: int) -> ask.TableSource:
    table = _readable_table(db, user, table_id)
    columns = [(c.name, c.dtype) for c in table.schema_columns]
    return ask.TableSource(table.id, table.name, table.qualified_name, table.namespace_id, columns)


def _prepare(user: Any, body: AskIn) -> tuple[int, str, Any, ask.AskRequest]:
    """The sources and the provider checked, and the task written, on one session closed before the model call."""
    _known_provider(body.provider)
    follows = _followed(user.id, body.follows) if body.follows is not None else None
    with get_db_context() as db:
        tables = [_table_source(db, user, table_id) for table_id in body.table_ids]
        files = [_checked_file(path, user.id) for path in body.files]
        provider = _configured_provider(db, user.id, body.provider, body.model, surface=ask.SURFACE)
        task = tasks.create_for(db, owner_id=user.id, kind="ask", request=body.model_dump(), provider=provider)
        request = ask.AskRequest(
            question=body.question, files=files, tables=tables, send_values=body.send_values, follows=follows
        )
        return task.id, task.task_uuid, provider, request


@router.post("/ask")
async def ask_route(
    body: AskIn, background_tasks: BackgroundTasks, current_user=Depends(get_current_active_user)
) -> dict[str, Any]:
    """Start an ask; answers ``{id, status}`` and runs the ask after the response.

    422 no source, more than six, or a file that is not CSV, Excel or Parquet · 404 unknown provider or table ·
    403 a table or file the caller may not read · 409 provider not configured · 503 AI off · 404 where sharing is on.
    With ``follows``: 404 no such answer of the caller's · 422 not an answer · 409 not finished.
    """
    count = len(body.files) + len(body.table_ids)
    if count == 0:
        raise HTTPException(status_code=422, detail="Name a file or a catalog table to ask about.")
    if count > ask.MAX_SOURCES:
        raise HTTPException(status_code=422, detail=f"Ask about at most {ask.MAX_SOURCES} files and tables at once.")
    task_id, task_uuid, provider, request = await asyncio.to_thread(_prepare, current_user, body)
    background_tasks.add_task(ask.run_task, task_id, current_user, provider, request)
    return {"id": task_uuid, "status": "queued"}


class ProfileIn(BaseModel):
    """One file or one catalog table to profile; ``send_values`` as for an ask."""

    file: str | None = Field(default=None, min_length=1)
    table_id: int | None = Field(default=None, ge=1)
    send_values: bool = True
    provider: str = Field(min_length=1)
    model: str | None = None


def _prepare_profile(user: Any, body: ProfileIn) -> tuple[int, str, Any, profile.ProfileRequest]:
    """The source and the provider checked, and the task written, as :func:`_prepare` does for an ask."""
    _known_provider(body.provider)
    with get_db_context() as db:
        if body.table_id is not None:
            request = profile.ProfileRequest(table=_table_source(db, user, body.table_id), send_values=body.send_values)
        else:
            request = profile.ProfileRequest(file=_checked_file(body.file, user.id), send_values=body.send_values)
        provider = _configured_provider(db, user.id, body.provider, body.model, surface=profile.SURFACE)
        question = f"What's in {profile.source_name(request)}?"
        task = tasks.create_for(
            db, owner_id=user.id, kind="profile", request={**body.model_dump(), "question": question}, provider=provider
        )
        return task.id, task.task_uuid, provider, request


@router.post("/profile")
async def profile_route(
    body: ProfileIn, background_tasks: BackgroundTasks, current_user=Depends(get_current_active_user)
) -> dict[str, Any]:
    """Start a profile of one file or table; answers ``{id, status}`` and profiles it after the response.

    422 neither or both of ``file`` and ``table_id``, or a file that is not CSV, Excel or Parquet · otherwise as
    ``POST /ask``.
    """
    if (body.file is None) == (body.table_id is None):
        raise HTTPException(status_code=422, detail="Name one file or one catalog table to profile.")
    task_id, task_uuid, provider, request = await asyncio.to_thread(_prepare_profile, current_user, body)
    background_tasks.add_task(profile.run_task, task_id, current_user, provider, request)
    return {"id": task_uuid, "status": "queued"}


@router.get("/tasks")
async def list_tasks(current_user=Depends(get_current_active_user)) -> list[dict[str, Any]]:
    """The caller's own tasks, newest first."""
    return await asyncio.to_thread(tasks.list_own, current_user.id)


@router.get("/tasks/{task_id}")
async def read_task(task_id: str, current_user=Depends(get_current_active_user)) -> dict[str, Any]:
    """The caller's own task; another person's answers 404 like a missing one."""
    found = await asyncio.to_thread(tasks.read, current_user.id, task_id)
    if found is None:
        raise HTTPException(status_code=404, detail="Task not found")
    return found


def _kept_flow(user_id: int, task_uuid: str) -> tasks.TaskFlow:
    found = tasks.flow_of(user_id, task_uuid)
    if found is None:
        raise HTTPException(status_code=404, detail="Task not found")
    if found.code is None or found.payload is None:
        raise HTTPException(status_code=404, detail="This answer has no flow behind it.")
    return found


def _new_draft(user_id: int) -> Any:
    """An empty unregistered draft in the caller's session, as quick-create makes one."""
    flow_id = flow_file_handler.add_flow(user_id=user_id, persist=False)
    graph = flow_file_handler.get_flow(flow_id, user_id)
    graph._owner_user_id = user_id
    return graph


def _open_draft(user: Any, task_uuid: str) -> int:
    """The answer's flow as an unregistered draft in the caller's session, its nodes laid out in layers since the built
    payload stacks them."""
    kept = _kept_flow(user.id, task_uuid)
    info = _flowfile_data_to_flow_information(schemas.FlowfileData.model_validate(kept.payload))
    graph = _new_draft(user.id)
    flow_id = graph.flow_id
    with graph.rebuilding():
        populate_graph_from_flow_information(graph, info, owner_of=lambda _node_id: user.id)
        graph.apply_layout()
    graph.save_flow(graph.flow_settings.path)
    graph.mark_as_saved()
    return flow_id


@router.post("/tasks/{task_id}/open")
async def open_task_flow(task_id: str, current_user=Depends(get_current_active_user)) -> dict[str, int]:
    """Open the flow behind the caller's answer as a draft and answer its flow id; 404 when there is none."""
    return {"flow_id": await asyncio.to_thread(_open_draft, current_user, task_id)}


def _rerun(user: Any, task_uuid: str) -> None:
    kept = _kept_flow(user.id, task_uuid)
    if kept.status != "done":
        raise HTTPException(status_code=409, detail="The answer is not finished yet.")
    with get_db_context() as db:
        for source in kept.tables:
            if source.get("table_id") is not None:
                _readable_table(db, user, int(source["table_id"]))
            elif source.get("path"):
                _checked_file(source["path"], user.id)
    ask.rerun(kept.task_id, user.id, kept.code)


@router.post("/tasks/{task_id}/rerun")
async def rerun_task(task_id: str, current_user=Depends(get_current_active_user)) -> dict[str, Any]:
    """Run the flow behind the caller's answer again and write the sentence from today's rows, with no model call.

    404 no such task or no flow · 409 not finished · 403/404/422 a source the caller may no longer read.
    """
    await asyncio.to_thread(_rerun, current_user, task_id)
    return await asyncio.to_thread(tasks.read, current_user.id, task_id)


class VerdictIn(BaseModel):
    """Right or not right, with an optional note."""

    verdict: str
    note: str | None = Field(default=None, max_length=1000)

    @field_validator("verdict")
    @classmethod
    def _known(cls, value: str) -> str:
        if value not in contract.VERDICTS:
            raise ValueError(f"verdict is one of {sorted(contract.VERDICTS)}")
        return value


@router.post("/tasks/{task_id}/verdict")
async def give_verdict(task_id: str, body: VerdictIn, current_user=Depends(get_current_active_user)) -> dict[str, Any]:
    """Keep the caller's verdict on their answer; 404 no such task · 409 not finished."""
    kept = await asyncio.to_thread(tasks.set_verdict, current_user.id, task_id, body.verdict, body.note)
    if kept is None:
        raise HTTPException(status_code=404, detail="Task not found")
    if not kept:
        raise HTTPException(status_code=409, detail="The answer is not finished yet.")
    return await asyncio.to_thread(tasks.read, current_user.id, task_id)
