"""``/ai/assistant/tasks/{id}``: what a judged answer adds to the semantic model, behind ``FEATURE_FLAG_AI`` (503 when
off) and answering 404 where sharing is on, for a signed-in person and their own answers only (another person's reads
as missing). No trailing slashes, and never a 401 of their own.

``GET …/knowledge`` answers whether the answer can keep a fact, the joins its code made and where a fact can go.
``POST …/fact/draft`` has the model word a fact from the person's reason in one call, and answers nulls when AI is not
set up; a draft the model was asked for writes a ``fact_draft`` record of what was sent once the answer has gone, and
answers its ``record_id``. ``POST …/fact`` and ``POST …/remember`` write a fact or a join as the person
(:mod:`knowledge`), its history naming the answer's question; a fact answers ``too_long`` when the text at its place is
longer than the ask sends, and a join the service's check refuses is a 422 with its sentence.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import asdict
from typing import Any, Literal

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException
from pydantic import BaseModel, Field

from flowfile_core.ai import call, record
from flowfile_core.ai.data_rule import withheld_for
from flowfile_core.ai.feature_flag import require_ai_enabled
from flowfile_core.ai.place_record import write_after
from flowfile_core.assistant import knowledge, tasks
from flowfile_core.assistant.routes import _desktop_only
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.catalog.access import AccessResolver
from flowfile_core.catalog.semantic.service import SemanticModelService
from flowfile_core.database.connection import get_db_context
from flowfile_core.routes.catalog import handle_catalog_exceptions

logger = logging.getLogger(__name__)

router = APIRouter(dependencies=[Depends(require_ai_enabled), Depends(_desktop_only)])


class JoinOut(BaseModel):
    """A join the answer's code made; ``known`` when the model holds it already, accepted or open."""

    index: int
    label: str
    known: bool


class PlaceOut(BaseModel):
    """Where a fact can go."""

    kind: Literal["column", "table", "schema"]
    table_id: int
    column: str | None = None
    label: str


class KnowledgeOut(BaseModel):
    can_save: bool
    why_not: str | None = None
    joins: list[JoinOut] = Field(default_factory=list)
    places: list[PlaceOut] = Field(default_factory=list)


class DraftIn(BaseModel):
    """Why the answer was not right, in the person's words; the provider and model as every AI request names them."""

    reason: str = Field(min_length=1, max_length=knowledge.TEXT_CHARS)
    provider: str | None = Field(default=None, min_length=1)
    model: str | None = None


class DraftOut(BaseModel):
    """The place the model suggests (an index of ``places``) and its words; both null when it gave none. ``record_id``
    names the AI record when the model was asked."""

    place_index: int | None = None
    text: str | None = None
    record_id: str | None = None


class FactIn(BaseModel):
    """A fact the person words and places: a column's or a table's description, or a line of a schema's
    instructions (named by a table in it). ``drafted`` when the words started as the model's draft."""

    kind: Literal["column", "table", "schema"]
    table_id: int = Field(ge=1)
    column: str | None = None
    text: str = Field(min_length=1, max_length=knowledge.TEXT_CHARS)
    drafted: bool = False


class RememberIn(BaseModel):
    index: int = Field(ge=0)


class SavedOut(BaseModel):
    """``accepted`` when it counts at once, ``waiting`` when it waits for review. ``too_long`` when the text at the
    place is now longer than the ask sends a model: the new fact is first, the end of the rest is not read."""

    status: Literal["accepted", "waiting"]
    label: str
    too_long: bool = False


def _answer(user: Any, task_id: str) -> tasks.TaskFlow:
    found = tasks.flow_of(user.id, task_id)
    if found is None:
        raise HTTPException(status_code=404, detail="Task not found")
    return found


def _service(db: Any, user: Any) -> SemanticModelService:
    return SemanticModelService(db, user, AccessResolver(db, user))


def _saveable(user: Any, task_id: str, db: Any) -> tuple[SemanticModelService, knowledge.Knowledge, tasks.TaskFlow]:
    found = _answer(user, task_id)
    service = _service(db, user)
    k = knowledge.read(service, found.code, found.tables)
    if not k.can_save:
        raise HTTPException(status_code=422, detail=k.why_not)
    return service, k, found


@router.get("/tasks/{task_id}/knowledge", response_model=KnowledgeOut)
@handle_catalog_exceptions()
def read_knowledge(task_id: str, current_user=Depends(get_current_active_user)) -> dict[str, Any]:
    """What the caller's answer can keep: 404 another person's or none."""
    found = _answer(current_user, task_id)
    with get_db_context() as db:
        k = knowledge.read(_service(db, current_user), found.code, found.tables)
    return {
        "can_save": k.can_save,
        "why_not": k.why_not,
        "joins": [{"index": i, "label": j.label, "known": j.known is not None} for i, j in enumerate(k.joins)],
        "places": [asdict(p) for p in k.places],
    }


@handle_catalog_exceptions()
def _draft_input(user: Any, task_id: str, body: DraftIn) -> tuple[Any, list[Any], set[int], record.Sent] | None:
    """The provider, the draft's prompt, the places sent and what goes; ``None`` when nothing can be drafted (no
    place, or AI not set up)."""
    found = _answer(user, task_id)
    with get_db_context() as db:
        k = knowledge.read(_service(db, user), found.code, found.tables)
        if not k.can_save:
            return None
        try:
            provider = call.resolve(db, user.id, provider=body.provider, model=body.model, surface=knowledge.SURFACE)
        except call.AiNotSetUp:
            return None
        withheld = withheld_for(db, list(k.tables))
    question = (tasks.read(user.id, task_id) or {}).get("question") or ""
    messages, sent = knowledge.draft_messages(question, body.reason, k, withheld)
    return provider, messages, sent, knowledge.draft_sent(k, withheld, sent)


@router.post("/tasks/{task_id}/fact/draft", response_model=DraftOut)
async def draft_fact(
    task_id: str, body: DraftIn, background: BackgroundTasks, current_user=Depends(get_current_active_user)
) -> dict[str, Any]:
    """The model's wording of a fact from the person's reason, and the place it suggests; nulls when AI is not set up
    or gave nothing usable. Sends no data values and no kept-back column. 404 another person's answer or none."""
    prepared = await asyncio.to_thread(_draft_input, current_user, task_id, body)
    if prepared is None:
        return {"place_index": None, "text": None}
    provider, messages, sent, went = prepared
    usage = record.Usage()
    failed, place_index, text = None, None, None
    try:
        payload = await call.ask_json(
            provider,
            messages,
            surface=knowledge.SURFACE,
            user_id=current_user.id,
            usage=usage,
            max_tokens=knowledge.MAX_TOKENS,
        )
        place_index, text = knowledge.read_draft(payload, sent)
    except call.ModelUnavailable as exc:
        logger.warning("assistant fact draft: %s", exc)
        failed = (exc.reason, str(exc))
    went.calls = ["fact_draft"] * usage["calls"]
    record_id = write_after(
        background,
        owner_id=current_user.id,
        kind="fact_draft",
        request={"task_id": task_id, "reason": body.reason},
        provider=provider,
        sent=went,
        usage=usage,
        failed=failed,
        state={"place_index": place_index, "text": text},
    )
    return {"place_index": place_index, "text": text, "record_id": record_id}


@router.post("/tasks/{task_id}/fact", response_model=SavedOut)
@handle_catalog_exceptions()
def save_fact(task_id: str, body: FactIn, current_user=Depends(get_current_active_user)) -> dict[str, Any]:
    """Write the person's fact first at a place of their answer, as them, its history naming the answer's question.
    404 another person's answer or none · 422 a place the answer did not read, a blank text, or an answer that keeps no
    fact · 403 a schema the caller may not change."""
    with get_db_context() as db:
        service, k, found = _saveable(current_user, task_id, db)
        place = k.place(body.kind, body.table_id, body.column)
        if place is None:
            raise HTTPException(status_code=422, detail=knowledge.NOT_A_PLACE)
        text = " ".join(body.text.split())
        if not text:
            raise HTTPException(status_code=422, detail=knowledge.NO_TEXT)
        comment = knowledge.source_comment(found.question, body.drafted)
        status, too_long = knowledge.save_fact(service, k, place, text, comment=comment)
    return {"status": status, "label": place.label, "too_long": too_long}


@router.post("/tasks/{task_id}/remember", response_model=SavedOut)
@handle_catalog_exceptions()
def remember_join(task_id: str, body: RememberIn, current_user=Depends(get_current_active_user)) -> dict[str, Any]:
    """Propose one of the answer's joins as the person, through the service's join check. 404 another person's
    answer or none · 422 no such join, or the check's refusal (a reversed or many-to-many join) with its sentence. Its
    history names the answer's question."""
    with get_db_context() as db:
        service, k, found = _saveable(current_user, task_id, db)
        if body.index >= len(k.joins):
            raise HTTPException(status_code=422, detail="This answer made no such join.")
        join = k.joins[body.index]
        status = knowledge.remember(service, k, join, comment=knowledge.source_comment(found.question))
    return {"status": status, "label": join.label}
