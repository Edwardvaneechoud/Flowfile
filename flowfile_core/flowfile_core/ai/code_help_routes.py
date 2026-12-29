"""``POST /ai/code_help``: write, fix or explain the code in an editor (:mod:`flowfile_core.ai.code_help`).

Mounted under ``/ai``; auth and the feature flag come from the parent router. The answer is JSON, not a stream. Nothing
is saved or run: the browser shows the code as a change the person keeps or discards.
"""

from __future__ import annotations

import asyncio
import re
from types import SimpleNamespace
from typing import Any

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy.orm import Session

from flowfile_core import flow_file_handler
from flowfile_core.ai import code_help, data_rule, record
from flowfile_core.ai.call import resolve
from flowfile_core.ai.chart_routes import table_source
from flowfile_core.ai.place_record import degraded, node_name, source, write_after
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.database.connection import get_db

router = APIRouter()

MAX_PROMPT = 2000
MAX_CODE = 60_000
MAX_CELLS = 200
MAX_FRAMES = 100
MAX_FRAME_COLUMNS = 500
_QUOTED = re.compile(r""""[^"\n]*"|'[^'\n]*'""")
_REFUSED_ANSWERS = frozenset({"no_code", "unchanged"})


class CellIn(BaseModel):
    id: str = Field(max_length=200)
    code: str = Field(max_length=MAX_CODE)


class FrameIn(BaseModel):
    """A frame the kernel holds, as the last run left it: its name and its columns with their types."""

    name: str = Field(max_length=200)
    columns: list[tuple[str, str]] = Field(default_factory=list)

    @field_validator("columns", mode="before")
    @classmethod
    def _first_columns(cls, value: Any) -> Any:
        """A frame can be wider than a prompt shows: the rest is left out, never refused."""
        return value[:MAX_FRAME_COLUMNS] if isinstance(value, list) else value


class CodeHelpRequest(BaseModel):
    """One request from an editor.

    A step names its ``flow_id`` and ``node_id`` and the editor's ``code``; a Python Script step also its ``cells`` and
    the ``cell_id`` being written. The flow's notebook names ``flow_id``, ``cells`` and ``cell_id`` (``kernel`` when its
    cells run on one); a catalog notebook ``cells`` and ``cell_id``. Code that runs on a kernel also names its
    ``kernel_id``, whose packages the model is told, and the ``frames`` it holds. ``cells`` are the
    Python cells in order; ``code`` is the code of the cell being written.
    """

    model_config = ConfigDict(extra="forbid")

    place: code_help.Place
    action: code_help.Action = "write"
    prompt: str = Field(default="", max_length=MAX_PROMPT)
    code: str = Field(default="", max_length=MAX_CODE)
    error: str | None = Field(default=None, max_length=50_000)
    flow_id: int | None = None
    node_id: int | None = None
    cells: list[CellIn] = Field(default_factory=list, max_length=MAX_CELLS)
    cell_id: str | None = Field(default=None, max_length=200)
    kernel: bool = False
    frames: list[FrameIn] = Field(default_factory=list)
    kernel_id: str | None = Field(default=None, max_length=200)
    provider: str | None = Field(default=None, min_length=1)
    model: str | None = None
    send_values: bool | None = None

    @field_validator("frames", mode="before")
    @classmethod
    def _first_frames(cls, value: Any) -> Any:
        """A kernel can hold more frames than a prompt shows: the rest is left out, never refused."""
        return value[:MAX_FRAMES] if isinstance(value, list) else value


class ColumnOut(BaseModel):
    name: str
    data_type: str


class CodeHelpResponse(BaseModel):
    """``code`` is the whole text for the editor, ``None`` when there is nothing to put there (``reason`` says why).

    ``checked`` is ``ok`` (it fits the data), ``problem`` (``problem`` says what is wrong, on ``line`` when known) or
    ``not_checked``; ``columns`` is what the code gives, when that could be told.
    """

    code: str | None = None
    explanation: str | None = None
    checked: code_help.code_check.State = "not_checked"
    problem: str | None = None
    line: int | None = None
    columns: list[ColumnOut] = Field(default_factory=list)
    reason: str | None = None
    provider: str | None = None
    model: str | None = None
    record_id: str | None = None
    sent: dict[str, Any] | None = None


def _flow_and_node(body: CodeHelpRequest, user_id: int) -> tuple[Any, Any]:
    """The open flow and, for a step, its node; a 422 for one that is not there or not of the step's type."""
    if body.place == "notebook":
        return None, None
    flow = flow_file_handler.get_flow(body.flow_id, user_id) if body.flow_id is not None else None
    if flow is None:
        raise HTTPException(status_code=422, detail="This flow is not open.")
    if body.place == "flow_notebook":
        return flow, None
    node = flow.get_node(body.node_id) if body.node_id is not None else None
    if node is None:
        raise HTTPException(status_code=422, detail="This step is no longer on the canvas.")
    if node.node_type != body.place:
        raise HTTPException(status_code=422, detail="This step holds another kind of code.")
    return flow, node


def _kept_in_kernel_frames(db: Session, frames: list[FrameIn]) -> frozenset[str]:
    """The columns of a kernel's frames named like a column kept from AI in any table of this catalog: a frame outlives
    the cell that read its table, so no cell may name that table any more. All of them when those names cannot be
    read."""
    columns = {name for frame in frames for name, _ in frame.columns}
    if not columns:
        return frozenset()
    kept, complete = data_rule.all_local_kept_names(db)
    return frozenset(columns & kept if complete else columns)


def _build(asked: code_help.Asked, body: CodeHelpRequest, flow: Any, node: Any, user: Any, db: Session) -> None:
    """What the model may see and how its code is checked; reads the flow and the catalog, so runs in a thread."""
    cells = [(cell.id, cell.code) for cell in body.cells]
    code = "\n".join([body.code, *(cell.code for cell in body.cells)])
    asked.kept = data_rule.kept_columns(
        db, flow or SimpleNamespace(nodes=[]), user.id, data_rule.query_tables(db, code)
    ) | _kept_in_kernel_frames(db, body.frames)
    # Only a table the code names in quotes is one it reads; a variable can share a table's name.
    table_ids = data_rule.query_tables(db, "\n".join(_QUOTED.findall(code)))
    if asked.kept:
        asked.values = False
    asked.packages = code_help.kernel_packages(body.kernel_id, user.id)
    frames = [code_help.Frame(frame.name, frame.columns, known=bool(frame.columns)) for frame in body.frames]
    if node is not None:
        code_help.step_context(
            asked, flow=flow, node=node, user_id=user.id, cells=cells, cell_id=body.cell_id, held=frames
        )
    elif flow is not None:
        code_help.flow_notebook_context(asked, flow=flow, user=user, db=db, cells=cells, cell_id=body.cell_id or "")
    else:
        code_help.notebook_context(
            asked, user=user, db=db, cells=cells, cell_id=body.cell_id or "", frames=frames, table_ids=table_ids
        )


@router.post("/code_help", response_model=CodeHelpResponse, tags=["ai"])
async def code_help_route(
    body: CodeHelpRequest,
    background: BackgroundTasks,
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),
) -> CodeHelpResponse:
    """404 unknown provider, 409 ``AI_NOT_SET_UP``, 422 a flow or step that is not there or a request with nothing to
    do, 503 AI off. What the model gets wrong is a 200 with a ``reason``."""
    flow, node = _flow_and_node(body, current_user.id)
    if body.action == "write" and not body.prompt.strip():
        raise HTTPException(status_code=422, detail="Say what the code should do.")
    if body.action != "write" and not body.code.strip():
        raise HTTPException(status_code=422, detail="There is no code to work on.")
    if body.place in ("flow_notebook", "notebook") and not any(cell.id == body.cell_id for cell in body.cells):
        raise HTTPException(status_code=422, detail="This cell is no longer in the notebook.")
    provider = resolve(db, current_user.id, provider=body.provider, model=body.model, surface=code_help.SURFACE)
    asked = code_help.Asked(
        place=body.place,
        action=body.action,
        prompt=body.prompt.strip(),
        code=body.code,
        error=(body.error or "").strip(),
        kernel=body.kernel,
        values=data_rule.may_send_values(body.send_values, provider),
    )
    await asyncio.to_thread(_build, asked, body, flow, node, current_user, db)
    usage = record.Usage()
    answer = await code_help.help_with_code(asked, provider=provider, user_id=current_user.id, usage=usage)
    sent_rows = [frame.rows_sampled if asked.values else 0 for frame in asked.frames]
    sources = [{**source(node_name(node), "node"), "rows_sampled": sum(sent_rows)}] if node is not None else []
    sources += [
        {**source(frame.name, "node", len(frame.columns)), "rows_sampled": rows}
        for frame, rows in zip(asked.frames, sent_rows, strict=True)
        if node is None
    ]
    sources += [
        {
            **table_source(table["qualified_name"], len(table["columns"]), 0),
            "rows_sampled": int(table.get("rows_sampled") or 0) if asked.values else 0,
            "offered": True,
            "id": table["id"],
            **({"virtual": True} if table.get("virtual") else {}),
        }
        for table in asked.offered
    ]
    sent = record.Sent(
        level="values" if asked.values else "structure",
        sources=sources,
        calls=["node_code"] * usage["calls"],
        on_device=asked.values and data_rule.is_on_device(provider),
    )
    record_id = write_after(
        background,
        owner_id=current_user.id,
        kind="node_code",
        request={"prompt": body.prompt, "place": body.place, "action": body.action, "send_values": body.send_values},
        provider=provider,
        sent=sent,
        usage=usage,
        outcome="explanation" if body.action == "explain" or answer.reason in _REFUSED_ANSWERS else "proposed",
        failed=degraded(answer.reason) if answer.reason and answer.reason not in _REFUSED_ANSWERS else None,
        state={"node_type": body.place},
        flow_id=body.flow_id,
    )
    return CodeHelpResponse(
        code=answer.code,
        explanation=answer.explanation,
        checked=answer.check.state,
        problem=answer.check.problem,
        line=answer.check.line,
        columns=[ColumnOut(name=name, data_type=dtype) for name, dtype in answer.check.columns],
        reason=answer.reason,
        provider=getattr(provider, "name", None),
        model=getattr(provider, "model", None),
        record_id=record_id,
        sent=sent.as_dict(),
    )


__all__ = ["CodeHelpRequest", "CodeHelpResponse", "router"]
