"""``POST /ai/flow_description``: a first draft of a flow's description.

Mounted under ``/ai``; auth and the feature flag come from the parent router. The answer is JSON, not a stream, and
nothing is stored: the editor puts the draft in its text box, where the person changes, applies or drops it
(``POST /editor/flow_description/`` is the write, ``PUT /catalog/flows/{id}`` on the catalog's page).

A request names the flow open in the caller's session, or a catalog registration. A registration is always read from
its saved file, also while the flow is open: the text goes into that file, so it may not tell of unsaved steps.

The flow is read as :mod:`flowfile_core.ai.docgen_routes` reads it, every step through
:func:`flowfile_core.ai.context.render_prompt_context` on the ``docgen`` surface (the model is picked and logged as
``flow_description``), but always structure only, the on-device model included: a description is saved with the flow,
shown in the catalog and travels in a share link, so no data value may find its way into one. Columns kept back from AI
are left out as everywhere (:func:`flowfile_core.ai.data_rule.kept_columns`), also from the flow's name.

The text asked for starts with the summary the catalog and the chat read
(:func:`flowfile_core.schemas.flow_description.flow_summary`). One ``flow_description`` record per request says what
was sent; the draft itself is not kept with it.
"""

from __future__ import annotations

import asyncio
import logging
from contextlib import ExitStack
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field, model_validator
from sqlalchemy.orm import Session

from flowfile_core import flow_file_handler
from flowfile_core.ai import record
from flowfile_core.ai.assist_stream import flow_sent
from flowfile_core.ai.call import ModelUnavailable, ask_model, resolve
from flowfile_core.ai.context import render_prompt_context
from flowfile_core.ai.data_rule import kept_columns, without_names
from flowfile_core.ai.place_record import close_record, fail_record, flow_name, open_record
from flowfile_core.ai.providers import LOCAL_PROVIDER_ID, Message
from flowfile_core.ai.providers.base import ChatResponse, Provider
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.database.connection import get_db
from flowfile_core.schemas.flow_description import clean_flow_description
from shared.storage_config import require_flow_in_storage

logger = logging.getLogger(__name__)

router = APIRouter()

SURFACE = "flow_description"
KIND = "flow_description"
CONTEXT_SURFACE = "docgen"
MAX_TOKENS = 4096
NO_STEPS = "This flow has no steps yet, so there is nothing to describe."
UNREADABLE = "The flow's file could not be read."


class FlowDescriptionRequest(BaseModel):
    """Body for ``POST /ai/flow_description``: an open flow's ``flow_id`` or a saved flow's ``registration_id``."""

    flow_id: int | None = None
    registration_id: int | None = None
    provider: str | None = Field(default=None, min_length=1)  # None → first configured, else on-device
    model: str | None = None

    @model_validator(mode="after")
    def _one_flow(self) -> FlowDescriptionRequest:
        if (self.flow_id is None) == (self.registration_id is None):
            raise ValueError("Give either flow_id or registration_id.")
        return self


class FlowDescriptionResponse(BaseModel):
    """``description`` is the draft, in Markdown; ``record_id`` names the request's AI record."""

    description: str
    record_id: str | None = None


def _request_text(rendered_flow: str, name: str) -> str:
    """The flow as the context renders it, then what to write about it."""
    return (
        f"{rendered_flow}\n\n"
        "## Description request\n\n"
        f"Flow name: `{name}`\n\n"
        "Write the description that is saved with this flow. People read it to choose which flow to use, and an "
        "assistant reads only its first paragraph to say which flow fits a question. Use this structure:\n\n"
        "1. First paragraph: one or two plain sentences that say what the flow does and which questions its result "
        "answers. Use the words a person would use to ask such a question. No heading above it, no list and no "
        "Markdown marks in it.\n"
        "2. Then, after a blank line, short notes as a `- ` list, at most five, only where the steps show something "
        "worth knowing before using the result: which rows are left out, how inputs are combined, what one row of "
        "the result is, where the result is written. When the steps show no such thing, stop after the first "
        "paragraph.\n\n"
        "Rules:\n"
        "- Say only what the steps above show. Do not invent a purpose, a source, a column, a number or how often the "
        "flow runs. When the steps do not show what the data is about, say plainly what is done to it.\n"
        "- Marks such as `<value>`, `<kept back>` and `<left out>` stand for something that is not shown to you. "
        "Never write such a mark, and never guess what it stands for: say that the rows are filtered on `region`, not "
        "on which region.\n"
        "- Do not go through the steps one by one, and do not write node ids.\n"
        "- Write plain, short sentences.\n"
        "- Do not say how to change the flow, and do not write about yourself or this request.\n"
        "- Output the description only: no title, no code fences.\n"
    )


def _messages(db: Session, flow: Any, user_id: int, provider: Provider, name: str) -> tuple[list[Message], record.Sent]:
    """What the model is asked and what that sent; reads the flow and the catalog, so runs in a thread."""
    local = provider.name == LOCAL_PROVIDER_ID
    kept = kept_columns(db, flow, user_id)
    ctx = render_prompt_context(
        flow,
        [node.node_id for node in flow.nodes],
        surface=CONTEXT_SURFACE,
        compact_settings=local,
        max_columns_per_node=12 if local else None,
        local=local,
        send_values=False,
        kept_columns=kept,
        user_id=user_id,
        reference_for_flow=True,
    )
    asked = _request_text(ctx.user, " ".join(without_names(name, kept).split()))
    messages = [Message(role="system", content=ctx.system), Message(role="user", content=asked)]
    return messages, flow_sent(ctx, name=name, kind="flow", values=False, kept=kept)


def _registration(db: Session, user: Any, registration_id: int) -> Any:
    """The registration, when the caller may use it and its file is there."""
    from flowfile_core.catalog import CatalogService, FlowNotFoundError, NotAuthorizedError
    from flowfile_core.catalog.access import AccessResolver
    from flowfile_core.catalog.repository import SQLAlchemyCatalogRepository

    service = CatalogService(SQLAlchemyCatalogRepository(db), access=AccessResolver(db, user))
    try:
        registration = service.get_flow(registration_id=registration_id, user_id=user.id)
    except (FlowNotFoundError, NotAuthorizedError):
        raise HTTPException(status_code=404, detail="Flow not found") from None
    if not registration.file_exists:
        raise HTTPException(status_code=422, detail=UNREADABLE)
    return registration


def _saved_messages(
    db: Session, registration: Any, user_id: int, provider: Provider
) -> tuple[list[Message], record.Sent]:
    """:func:`_messages` of a registration's saved file, built as a graph for this call only."""
    from flowfile_core.flowfile.manage.ephemeral_graph import ephemeral_flow_graph

    with ExitStack() as built:
        try:
            path = require_flow_in_storage(Path(registration.flow_path))
            flow = built.enter_context(ephemeral_flow_graph(path, user_id))
        except Exception:  # noqa: BLE001 - whatever is wrong with the file, there is nothing to describe
            logger.warning("Could not read registered flow %s to describe it", registration.id, exc_info=True)
            raise HTTPException(status_code=422, detail=UNREADABLE) from None
        if not flow.nodes:
            raise HTTPException(status_code=422, detail=NO_STEPS)
        messages, sent = _messages(db, flow, user_id, provider, registration.name)
    for flow_source in sent.sources:
        flow_source.pop("open", None)
    return messages, sent


def _draft(response: ChatResponse) -> str:
    """The reply as a description: without a model's thinking or a code fence around the whole of it.

    Raises:
        ModelUnavailable: when the reply is empty, was cut off, or is longer than a description may be.
    """
    from flowfile_core.ai.local_model.code_build import fenced_blocks

    if response.finish_reason == "length":
        raise ModelUnavailable("The model's answer was cut off before it was finished.", "cut_off")
    text, blocks = fenced_blocks(response.content or "")
    if len(blocks) == 1 and blocks[0].group(0) == text:
        text = blocks[0].group(2)
    try:
        text = clean_flow_description(text)
    except ValueError:
        raise ModelUnavailable("The model's answer was too long for a description.", "too_long") from None
    if not text:
        raise ModelUnavailable("The model's answer was empty.", "empty_response")
    return text


@router.post("/flow_description", response_model=FlowDescriptionResponse, tags=["ai"])
async def draft_flow_description(
    body: FlowDescriptionRequest,
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),
) -> FlowDescriptionResponse:
    """Draft a description of the open flow ``flow_id`` or the saved flow ``registration_id``; the flow itself is left
    as it is.

    Errors: 404 unknown provider, or a registration that is not there or not the caller's to use · 409
    ``AI_NOT_SET_UP`` / local model not installed · 422 a flow that is not open in the caller's session, whose file
    cannot be read or that has no steps · 503 AI off, or the model gave no usable answer (one sentence).
    """
    from flowfile_core.ai.local_model import manager

    flow = registration = None
    if body.registration_id is not None:
        registration = await asyncio.to_thread(_registration, db, current_user, body.registration_id)
    else:
        flow = flow_file_handler.get_flow(body.flow_id, current_user.id)
        if flow is None:
            raise HTTPException(status_code=422, detail="This flow is not open.")
        if not flow.nodes:
            raise HTTPException(status_code=422, detail=NO_STEPS)

    provider = resolve(db, current_user.id, provider=body.provider, model=body.model, surface=SURFACE)
    if registration is not None:
        messages, sent = await asyncio.to_thread(_saved_messages, db, registration, current_user.id, provider)
        request = {"registration_id": registration.id, "flow_name": registration.name}
    else:
        name = flow_name(flow) or f"Flow {flow.flow_id}"
        messages, sent = await asyncio.to_thread(_messages, db, flow, current_user.id, provider, name)
        request = {"flow_id": body.flow_id}
    opened = await asyncio.to_thread(
        open_record,
        owner_id=current_user.id,
        kind=KIND,
        request=request,
        provider=provider,
        flow_id=body.flow_id,
        flow=flow,
    )
    usage = record.Usage()
    try:
        response = await ask_model(
            provider, messages, surface=SURFACE, user_id=current_user.id, usage=usage, max_tokens=MAX_TOKENS
        )
        description = _draft(response)
    except ModelUnavailable as exc:
        await asyncio.to_thread(fail_record, opened, exc.reason, str(exc))
        cause = exc.__cause__
        if isinstance(cause, manager.LocalModelNotInstalled):
            raise HTTPException(status_code=409, detail=str(cause)) from exc
        detail = str(cause) if isinstance(cause, manager.LocalModelError) else str(exc)
        raise HTTPException(status_code=503, detail=detail) from exc
    except Exception as exc:
        await asyncio.to_thread(fail_record, opened, "error", type(exc).__name__)
        raise
    sent.calls = [KIND] * usage["calls"]
    record_id = await asyncio.to_thread(close_record, opened, outcome="answered", sent=sent, usage=usage)
    return FlowDescriptionResponse(description=description, record_id=record_id)


__all__ = ["router"]
