"""``/ai/assistant``: the assistant's routes, behind ``FEATURE_FLAG_AI`` (503 when off), for a signed-in person, in
every mode: a file, a table, a flow or a task that is not the caller's answers as the route says for a missing one.
No trailing slashes, and never a 401 of their own. A table is named by its id: this catalog's own, or one a remote
catalog keeps (a negative id), read as that catalog answers the person (:func:`_table_source`).

``POST /ask`` checks the sources and the provider on one database session in a thread, writes the task and answers its
id at once; the ask runs after the response (:func:`ask.run_task`) and ``GET /tasks/{id}`` reads it back. With
``follows`` it changes the caller's earlier answer (:func:`ask.earlier`), over that answer's sources when it names
none; with ``find_tables`` and no source the assistant picks the tables (:mod:`find_tables`), the tables of the schema
or dashboard ``near`` names, or that the caller's open flow ``near`` names reads, first. With ``turns``, the chat's
turns before the question, the model reads the chat so far; they reach the run with the request in memory and are
never written with the task. ``GET /tasks``
lists the caller's own. The flow behind an answer opens as an unregistered draft (``POST /tasks/{id}/open``) and runs
again with no model call (``POST /tasks/{id}/rerun``); ``POST /tasks/{id}/verdict`` keeps the person's verdict.
``POST /profile`` starts a profile of one file or table the same way (:func:`profile.run_task`).

The provider is ``call.resolve``'s, as on every AI route: the one named, else the first the person has set up, else
the on-device model; 404 for an unknown name and 409 ``AI_NOT_SET_UP`` when nothing can answer. Every answer has a
response model; a task (:class:`TaskOut`) also carries the other keys its feature keeps.
"""

from __future__ import annotations

import asyncio
import os
from typing import Annotated, Any

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException
from pydantic import AfterValidator, BaseModel, ConfigDict, Field, field_validator

from flowfile_core import flow_file_handler
from flowfile_core.ai import diff
from flowfile_core.ai.call import resolve
from flowfile_core.ai.chart_routes import _readable_table
from flowfile_core.ai.feature_flag import require_ai_enabled
from flowfile_core.ai.local_model import oneshot
from flowfile_core.ai.memory import ChatTurn, History
from flowfile_core.ai.policy import require_ai_allowed
from flowfile_core.ai.record_routes import VerdictIn, VerdictOut
from flowfile_core.assistant import ask, flow_output, profile, sandbox, tasks
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.catalog import table_sources
from flowfile_core.database.connection import get_db_context
from flowfile_core.fileExplorer.workspace import checked_data_path
from flowfile_core.flowfile.manage.io_flowfile import (
    _flowfile_data_to_flow_information,
    populate_graph_from_flow_information,
)
from flowfile_core.routes.routes import editor_call
from flowfile_core.schemas import schemas

router = APIRouter(dependencies=[Depends(require_ai_enabled), Depends(require_ai_allowed)])


class StartedOut(BaseModel):
    """A task written and running after the response."""

    id: str
    status: str


class TaskLine(BaseModel):
    """One task in the caller's list."""

    id: str
    kind: str
    status: str
    outcome: str | None = None
    question: str | None = None
    sentence: str | None = None
    message: str | None = None
    verdict: VerdictOut | None = None
    created_at: str | None = None


class TaskOut(TaskLine):
    """A task as the dock reads it: these keys, and any other its feature keeps in its state. ``sent`` is
    ``record.Sent``'s shape and ``usage`` ``record.Usage``'s; a task written before they were one shape keeps its
    own. ``options``: other readings of the question the model offered, as requests the person can ask instead; the
    model's text, like ``model_said``, empty when there are none. ``reason`` ``model_cannot``: the model says the
    sources asked about cannot answer the question. ``table``: ``columns``, ``types``, the ``rows`` read (at most
    ``sandbox.DEFAULT_ROWS``), ``truncated`` and ``total_rows``, how many rows the result has in all (``None`` when
    that is not known)."""

    model_config = ConfigDict(extra="allow", protected_namespaces=())

    shape: str | None = None
    facts: list[dict[str, Any]] = Field(default_factory=list)
    label: str | None = None
    assumptions: list[dict[str, Any]] = Field(default_factory=list)
    table: dict[str, Any] | None = None
    code: str | None = None
    tables: list[dict[str, Any]] = Field(default_factory=list)
    sent: dict[str, Any] | None = None
    uses: list[str] = Field(default_factory=list)
    reason: str | None = None
    next_step: str | None = None
    model_said: dict[str, Any] | None = None
    options: list[str] = Field(default_factory=list)
    detail: str | None = None
    provider: str | None = None
    model: str | None = None
    usage: dict[str, int] | None = None
    error_code: str | None = None
    error_message: str | None = None
    follows: str | None = None
    changed: str | None = None
    profile: dict[str, Any] | None = None
    summary: dict[str, Any] | None = None
    questions: list[dict[str, Any]] = Field(default_factory=list)
    flags: list[dict[str, Any]] = Field(default_factory=list)
    not_translated: list[str] = Field(default_factory=list)


class OpenedOut(BaseModel):
    """The draft an answer's flow opened as."""

    flow_id: int


class NearIn(BaseModel):
    """The schema or the dashboard a question is asked from, or the flow open in the caller's session; the finder lists
    its tables first. One the caller may not read, a flow that is not open in the caller's session, or one that is gone,
    is ignored."""

    namespace_id: int | None = None
    dashboard_id: int | None = None
    flow_id: int | None = None


class OutputIn(BaseModel):
    flow_id: int
    node_id: int | None = None


def _a_row(table_id: int) -> int:
    if table_id == 0:
        raise ValueError("A catalog table's id is never 0")
    return table_id


TableId = Annotated[int, AfterValidator(_a_row)]
"""A catalog table's id: positive for a table of this catalog, negative for one a remote catalog keeps."""


class AskIn(BaseModel):
    """A question over files and catalog tables. ``send_values`` is the person's switch for sample rows, left out
    meaning no; the server's ``send_data_allowed`` can still withhold them. ``follows`` names the caller's earlier
    answer this question changes; with no file and no table it asks over that answer's own. ``find_tables``: with no
    file and no table, the assistant picks the tables (:mod:`find_tables`), those ``near`` first. ``turns``: the chat's
    settled turns before the question (:class:`memory.ChatTurn`), oldest first, an empty one dropped, never refused for
    their number or length; :func:`ask.turns_to_send` decides what a model gets of them.
    ``table_names``: the name the browser kept with a table id it sends again from an earlier answer; a remote
    catalog's id that names another table now is a 404 (:func:`_kept_table`)."""

    question: str = Field(min_length=1, max_length=2000)
    flow_output: OutputIn | None = None
    files: list[str] = Field(default_factory=list)
    table_ids: list[TableId] = Field(default_factory=list)
    table_names: dict[int, str] = Field(default_factory=dict, max_length=ask.MAX_SOURCES)
    send_values: bool | None = None
    provider: str | None = Field(default=None, min_length=1)
    model: str | None = None
    follows: str | None = Field(default=None, min_length=1, max_length=64)
    find_tables: bool = False
    near: NearIn | None = None
    turns: History = Field(default_factory=list)

    @field_validator("turns")
    @classmethod
    def _said_turns(cls, turns: list[ChatTurn]) -> list[ChatTurn]:
        return [t for t in turns if t.content.strip()]


_NO_SOURCE = "Name a file or a catalog table to ask about."
_NO_TABLE = "Catalog table not found"
_BRANCH_REFUSED = "This branch cannot run in a read-only answer. Select an earlier step or attach a table."


def _followed(user_id: int, task_uuid: str) -> tasks.Followed:
    """The caller's finished answer a follow-up changes; 404 another person's or none, 422 not an answer, 409 not
    finished."""
    found = tasks.followed(user_id, task_uuid)
    if found is None:
        raise HTTPException(status_code=404, detail="The answer this question follows was not found.")
    if found.kind != "ask":
        raise HTTPException(status_code=422, detail="Only an answer to a question can be followed up.")
    if found.status != "done":
        raise HTTPException(status_code=409, detail="The answer this question follows is not finished yet.")
    return found


def _checked_file(path: str, user_id: int) -> str:
    checked = checked_data_path(path, user_id)
    if not os.path.isfile(checked) or not checked.lower().endswith(ask.FILE_SUFFIXES):
        raise HTTPException(status_code=422, detail=f"{path} is not a CSV, Excel or Parquet file.")
    return checked


def _table_source(db: Any, user: Any, table_id: int) -> ask.TableSource:
    """The table as the catalog that keeps it shows it to ``user``: this catalog's own through the chart's check, a
    remote catalog's (a negative id) as that catalog answers the person, 404 like an unknown table when it does not."""
    if table_sources.remote_of(table_id) is None:
        table = _readable_table(db, user, table_id)
    else:
        try:
            table = table_sources.table_row(None, table_id, user.id)
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=_NO_TABLE) from exc
    columns = [(c.name, c.dtype) for c in table.schema_columns]
    source = getattr(table, "source", table_sources.LOCAL)
    return ask.TableSource(table.id, table.name, table.qualified_name, table.namespace_id, columns, source=source)


def _kept_table(db: Any, user: Any, kept: dict[str, Any]) -> ask.TableSource:
    """The table an earlier answer kept as its source, as ``user`` reads it now. A remote catalog's id is its own
    count, so under another sign-in it may name another table: one whose name is not the kept one is a 404."""
    table = _table_source(db, user, int(kept["table_id"]))
    if table_sources.is_remote(table.source) and table.qualified_name != kept.get("name"):
        raise HTTPException(status_code=404, detail=_NO_TABLE)
    return table


def _output(user: Any, flow_id: int, node_id: int | None, signature: str | None = None) -> flow_output.FlowOutput:
    flow = flow_file_handler.get_flow(flow_id, user.id)
    if flow is None:
        raise HTTPException(404, "Open the original flow in the Designer and ask again.")
    output = flow_output.snapshot(flow, node_id, signature)
    nodes = output.payload["nodes"]
    refusal = sandbox._payload_refusal(nodes, user.id)
    if isinstance(refusal, sandbox.VirtualTableRefusal):
        raise HTTPException(422, f"{refusal} Select a step that reads no virtual table, or attach another table.")
    if refusal:
        raise HTTPException(422, _BRANCH_REFUSED)
    ids = []
    for node in nodes:
        settings = node.get("setting_input") or {}
        if node["type"] == "catalog_reader":
            if table_sources.is_remote(settings.get("source")):
                raise HTTPException(422, _BRANCH_REFUSED)
            if not (table_id := settings.get("catalog_table_id")):
                raise HTTPException(422, "Choose a catalog table for the reader and ask again.")
            ids.append(table_id)
        if node["type"] == "read":
            file = settings.get("received_file") or {}
            checked_data_path(file.get("abs_file_path") or file["path"], user.id)
    if ids:
        with get_db_context() as db:
            for table_id in ids:
                _readable_table(db, user, table_id)
        if ask.withheld_columns(ids, user.id):
            raise HTTPException(403, "This branch uses data kept from AI. Select a different source.")
    return output


def _original_output(user: Any, source: dict) -> flow_output.FlowOutput:
    return _output(user, source["flow_id"], source["node_id"], source["signature"])


def _prepare(user: Any, body: AskIn) -> tuple[tasks.Opened, str, Any, ask.AskRequest]:
    """The sources and the provider checked, and the task written, on one session closed before the model call. A
    follow-up naming no source takes the followed answer's, in their stored order."""
    found = _followed(user.id, body.follows) if body.follows is not None else None
    table_ids, paths = body.table_ids, body.files
    output = None
    if body.flow_output:
        if table_ids or paths or body.find_tables or found:
            raise HTTPException(422, "Ask about one step or choose files and tables separately.")
        output = _output(user, body.flow_output.flow_id, body.flow_output.node_id)
    inherited = found is not None and not table_ids and not paths
    kept: list[dict[str, Any]] = []
    if found is not None and inherited:
        kept = [t for t in found.tables if t.get("table_id") is not None]
        paths = [t["path"] for t in found.tables if t.get("path")]
        if found.tables and "flow_id" in found.tables[0]:
            output = _original_output(user, found.tables[0])
        elif not kept and not paths:
            raise HTTPException(status_code=422, detail=_NO_SOURCE)
    with get_db_context() as db:
        named = body.table_names
        tables = [
            _kept_table(db, user, {"table_id": i, "name": named[i]}) if i in named else _table_source(db, user, i)
            for i in table_ids
        ]
        tables += [_kept_table(db, user, source) for source in kept]
        files = [_checked_file(path, user.id) for path in paths]
        provider = resolve(db, user.id, provider=body.provider, model=body.model, surface=ask.SURFACE)
        # the turns' text is never kept with the task, and the names sent to check are the tables' own
        request_kept = body.model_dump(exclude={"turns", "table_names"})
        task = tasks.create_for(db, owner_id=user.id, kind="ask", request=request_kept, provider=provider)
        request = ask.AskRequest(
            output=output,
            question=body.question,
            files=files,
            tables=tables,
            send_values=body.send_values,
            follows=ask.earlier(found, inherited) if found is not None else None,
            find_tables=body.find_tables,
            near=(
                ask.Near(body.near.namespace_id, body.near.dashboard_id, body.near.flow_id)
                if body.near is not None
                else None
            ),
            turns=body.turns,
        )
        return tasks.opened(task), task.task_uuid, provider, request


@router.post("/ask", response_model=StartedOut)
async def ask_route(
    body: AskIn, background_tasks: BackgroundTasks, current_user=Depends(get_current_active_user)
) -> dict[str, Any]:
    """Start an ask; answers ``{id, status}`` and runs the ask after the response.

    422 no source without ``find_tables`` or ``follows``, more than six, or a file that is not CSV, Excel or Parquet ·
    404 unknown provider or table · 403 a table or file the caller may not read · 409 ``AI_NOT_SET_UP`` · 503 AI off.
    With ``follows``: 404 no such answer of the caller's · 422 not an answer, or no source
    named and none kept with it · 409 not finished.
    """
    count = len(body.files) + len(body.table_ids)
    if count == 0 and body.follows is None and not body.find_tables and not body.flow_output:
        raise HTTPException(status_code=422, detail=_NO_SOURCE)
    if count > ask.MAX_SOURCES:
        raise HTTPException(status_code=422, detail=f"Ask about at most {ask.MAX_SOURCES} files and tables at once.")
    task_id, task_uuid, provider, request = await asyncio.to_thread(_prepare, current_user, body)
    background_tasks.add_task(ask.run_task, task_id, current_user, provider, request)
    return {"id": task_uuid, "status": "queued"}


class ProfileIn(BaseModel):
    """One file or one catalog table to profile; ``send_values`` as for an ask. ``table_name``: the name the browser
    kept with ``table_id``, checked as an ask's ``table_names`` is."""

    file: str | None = Field(default=None, min_length=1)
    table_id: TableId | None = None
    table_name: str | None = None
    send_values: bool | None = None
    provider: str | None = Field(default=None, min_length=1)
    model: str | None = None


def _prepare_profile(user: Any, body: ProfileIn) -> tuple[tasks.Opened, str, Any, profile.ProfileRequest]:
    """The source and the provider checked, and the task written, as :func:`_prepare` does for an ask."""
    with get_db_context() as db:
        if body.table_id is not None:
            table = (
                _kept_table(db, user, {"table_id": body.table_id, "name": body.table_name})
                if body.table_name is not None
                else _table_source(db, user, body.table_id)
            )
            request = profile.ProfileRequest(table=table, send_values=body.send_values)
        else:
            request = profile.ProfileRequest(file=_checked_file(body.file, user.id), send_values=body.send_values)
        provider = resolve(db, user.id, provider=body.provider, model=body.model, surface=profile.SURFACE)
        question = f"What's in {profile.source_name(request)}?"
        request_kept = {**body.model_dump(exclude={"table_name"}), "question": question}
        task = tasks.create_for(db, owner_id=user.id, kind="profile", request=request_kept, provider=provider)
        return tasks.opened(task), task.task_uuid, provider, request


@router.post("/profile", response_model=StartedOut)
async def profile_route(
    body: ProfileIn, background_tasks: BackgroundTasks, current_user=Depends(get_current_active_user)
) -> dict[str, Any]:
    """Start a profile of one file or table; answers ``{id, status}`` and profiles it after the response.

    422 neither or both of ``file`` and ``table_id``, or a file that is not CSV, Excel or Parquet · 404 also a remote
    catalog's ``table_id`` that names another table than ``table_name`` now · otherwise as ``POST /ask``.
    """
    if (body.file is None) == (body.table_id is None):
        raise HTTPException(status_code=422, detail="Name one file or one catalog table to profile.")
    task_id, task_uuid, provider, request = await asyncio.to_thread(_prepare_profile, current_user, body)
    background_tasks.add_task(profile.run_task, task_id, current_user, provider, request)
    return {"id": task_uuid, "status": "queued"}


@router.get("/tasks", response_model=list[TaskLine])
async def list_tasks(current_user=Depends(get_current_active_user)) -> list[dict[str, Any]]:
    """The caller's own tasks, newest first."""
    return await asyncio.to_thread(tasks.list_own, current_user.id)


@router.get("/tasks/{task_id}", response_model=TaskOut)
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
    if "calculation" in kept.payload:
        raise HTTPException(409, "Add this calculation to its original flow instead.")
    info = _flowfile_data_to_flow_information(schemas.FlowfileData.model_validate(kept.payload))
    graph = _new_draft(user.id)
    flow_id = graph.flow_id
    with graph.rebuilding():
        populate_graph_from_flow_information(graph, info, owner_of=lambda _node_id: user.id)
        graph.apply_layout()
    graph.save_flow(graph.flow_settings.path)
    graph.mark_as_saved()
    return flow_id


@router.post("/tasks/{task_id}/open", response_model=OpenedOut)
async def open_task_flow(task_id: str, current_user=Depends(get_current_active_user)) -> dict[str, int]:
    """Open the flow behind the caller's answer as a draft and answer its flow id; 404 when there is none."""
    return {"flow_id": await asyncio.to_thread(_open_draft, current_user, task_id)}


class AddCalculationIn(BaseModel):
    flow_id: int


@router.post("/tasks/{task_id}/add", dependencies=[Depends(editor_call)])
def add_calculation(task_id: str, body: AddCalculationIn, current_user=Depends(get_current_active_user)) -> dict:
    """Apply exactly the steps behind an answer as one undoable edit, with no second model call."""
    user_id = current_user.id
    flow = flow_file_handler.get_flow(body.flow_id, user_id)
    if flow is None:
        raise HTTPException(404, "Open the original flow and try again.")
    with flow.edit_lock():
        kept = _kept_flow(user_id, task_id)
        spec = kept.payload.get("calculation")
        if (
            not spec
            or not spec["nodes"]
            or kept.outcome != "answer"
            or kept.status != "done"
            or not kept.tables
            or kept.tables[0].get("flow_id") != body.flow_id
        ):
            raise HTTPException(409, "Choose a calculation answered from this flow.")
        if kept.added:
            return {"node_ids": kept.added}
        _original_output(current_user, kept.tables[0])
        try:
            staged = oneshot._build_simple_diff(
                flow=flow,
                flow_id=body.flow_id,
                user_id=user_id,
                spec=spec,
                rationale="Add answer calculation",
                surface="assistant_ask",
            )
            change = diff.pop_diff(staged["diff_id"])
            if not change or staged["warnings"] or len(change.additions) != len(spec["nodes"]):
                raise HTTPException(422, "This calculation could not be added as steps.")
            applied = diff.apply_diff(flow, change)
        except HTTPException:
            raise
        except Exception as exc:
            raise HTTPException(422, "The calculation could not be added. Check the step and ask again.") from exc
        tasks.mark_added(user_id, task_id, applied.applied_node_ids)
        return {"node_ids": applied.applied_node_ids}


def _rerun(user: Any, task_uuid: str) -> None:
    kept = _kept_flow(user.id, task_uuid)
    if kept.status != "done":
        raise HTTPException(status_code=409, detail="The answer is not finished yet.")
    with get_db_context() as db:
        for source in kept.tables:
            if source.get("table_id") is not None:
                _kept_table(db, user, source)
            elif source.get("path"):
                _checked_file(source["path"], user.id)
    if kept.metric_query is not None:
        ask.rerun_metric(kept, user)
    else:
        output = _original_output(user, kept.tables[0]) if "calculation" in kept.payload else None
        if output:
            output.schema = kept.payload["schema"]
        with flow_output.using(output):
            ask.rerun(kept.task, user.id, kept.code, kept.tables, kept.question)


async def _read_or_404(owner_id: int, task_id: str) -> dict[str, Any]:
    """The task as the caller reads it; a 404 when it expired since it was written."""
    found = await asyncio.to_thread(tasks.read, owner_id, task_id)
    if found is None:
        raise HTTPException(status_code=404, detail="Task not found")
    return found


@router.post("/tasks/{task_id}/rerun", response_model=TaskOut)
async def rerun_task(task_id: str, current_user=Depends(get_current_active_user)) -> dict[str, Any]:
    """Run the flow behind the caller's answer again, or its approved metric, and write the sentence from today's rows,
    with no model call.

    404 no such task or no flow · 409 not finished · 403/404/422 a source the caller may no longer read.
    """
    await asyncio.to_thread(_rerun, current_user, task_id)
    return await _read_or_404(current_user.id, task_id)


@router.post("/tasks/{task_id}/verdict", response_model=TaskOut | None)
async def give_verdict(
    task_id: str, body: VerdictIn, current_user=Depends(get_current_active_user)
) -> dict[str, Any] | None:
    """Keep the caller's verdict on their answer, or take it back with ``null``, as ``POST /ai/records/{id}/verdict``
    does; 404 no such task · 409 not finished. ``null`` when taking it back left the task past its expiry."""
    kept = await asyncio.to_thread(tasks.set_verdict, current_user.id, task_id, body.verdict, body.note)
    if kept is None:
        raise HTTPException(status_code=404, detail="Task not found")
    if not kept:
        raise HTTPException(status_code=409, detail="The answer is not finished yet.")
    return await asyncio.to_thread(tasks.read, current_user.id, task_id)
