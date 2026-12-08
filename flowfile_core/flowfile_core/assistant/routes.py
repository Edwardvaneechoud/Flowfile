"""``/ai/assistant``: the assistant's routes, behind ``FEATURE_FLAG_AI`` (503 when off) and answering 404 where
sharing is on, for a signed-in person. No trailing slashes, and never a 401 of their own.

``POST /ask`` checks the sources and the provider on one database session in a thread, writes the task and answers its
id at once; the ask runs after the response (:func:`ask.run_task`) and ``GET /tasks/{id}`` reads it back.
"""

from __future__ import annotations

import asyncio
import os
from typing import Annotated, Any

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException
from pydantic import BaseModel, Field

from flowfile_core.ai.byok import ProviderNotConfiguredError, get_configured_provider
from flowfile_core.ai.chart_routes import _readable_table
from flowfile_core.ai.feature_flag import require_ai_enabled
from flowfile_core.ai.providers import UnknownProviderError, is_resolvable_provider, resolvable_provider_names
from flowfile_core.assistant import ask, tasks
from flowfile_core.auth import sharing
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.database.connection import get_db_context
from flowfile_core.fileExplorer.workspace import checked_data_path


def _desktop_only() -> None:
    """Every assistant route answers 404 where sharing is on, read per request."""
    if sharing.sharing_enabled():
        raise HTTPException(status_code=404, detail="Not Found")


router = APIRouter(dependencies=[Depends(require_ai_enabled), Depends(_desktop_only)])


class AskIn(BaseModel):
    """A question over files and catalog tables. ``send_values`` is the person's switch for sample rows; the
    server's ``send_data_allowed`` can still withhold them."""

    question: str = Field(min_length=1, max_length=2000)
    files: list[str] = Field(default_factory=list)
    table_ids: list[Annotated[int, Field(ge=1)]] = Field(default_factory=list)
    send_values: bool = True
    provider: str = Field(min_length=1)
    model: str | None = None


def _checked_file(path: str, user_id: int) -> str:
    checked = checked_data_path(path, user_id)
    if not os.path.isfile(checked) or not checked.lower().endswith(ask.FILE_SUFFIXES):
        raise HTTPException(status_code=422, detail=f"{path} is not a CSV, Excel or Parquet file.")
    return checked


def _prepare(user: Any, body: AskIn) -> tuple[int, str, Any, ask.AskRequest]:
    """The sources and the provider checked, and the task written, on one session closed before the model call."""
    if not is_resolvable_provider(body.provider):
        raise HTTPException(
            status_code=404, detail=f"Unknown provider {body.provider!r}; supported: {resolvable_provider_names()}"
        )
    with get_db_context() as db:
        tables = []
        for table_id in body.table_ids:
            table = _readable_table(db, user, table_id)
            columns = [(c.name, c.dtype) for c in table.schema_columns]
            tables.append(ask.TableSource(table.id, table.name, table.qualified_name, table.namespace_id, columns))
        files = [_checked_file(path, user.id) for path in body.files]
        try:
            provider = get_configured_provider(db, user.id, body.provider, surface=ask.SURFACE, model=body.model)
        except ProviderNotConfiguredError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except UnknownProviderError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        task = tasks.create(
            db,
            owner_id=user.id,
            kind="ask",
            request=body.model_dump(),
            provider=provider.name,
            model=getattr(provider, "model", None),
        )
        request = ask.AskRequest(question=body.question, files=files, tables=tables, send_values=body.send_values)
        return task.id, task.task_uuid, provider, request


@router.post("/ask")
async def ask_route(
    body: AskIn, background_tasks: BackgroundTasks, current_user=Depends(get_current_active_user)
) -> dict[str, Any]:
    """Start an ask; answers ``{id, status}`` and runs the ask after the response.

    422 no source, more than six, or a file that is not CSV, Excel or Parquet · 404 unknown provider or table ·
    403 a table or file the caller may not read · 409 provider not configured · 503 AI off · 404 where sharing is on.
    """
    count = len(body.files) + len(body.table_ids)
    if count == 0:
        raise HTTPException(status_code=422, detail="Name a file or a catalog table to ask about.")
    if count > ask.MAX_SOURCES:
        raise HTTPException(status_code=422, detail=f"Ask about at most {ask.MAX_SOURCES} files and tables at once.")
    task_id, task_uuid, provider, request = await asyncio.to_thread(_prepare, current_user, body)
    background_tasks.add_task(ask.run_task, task_id, current_user, provider, request)
    return {"id": task_uuid, "status": "queued"}


@router.get("/tasks/{task_id}")
async def read_task(task_id: str, current_user=Depends(get_current_active_user)) -> dict[str, Any]:
    """The caller's own task; another person's answers 404 like a missing one."""
    found = await asyncio.to_thread(tasks.read, current_user.id, task_id)
    if found is None:
        raise HTTPException(status_code=404, detail="Task not found")
    return found
