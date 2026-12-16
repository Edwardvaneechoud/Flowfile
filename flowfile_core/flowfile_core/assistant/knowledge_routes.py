"""``/ai/assistant/tasks/{id}``: what a judged answer adds to the semantic model, behind ``FEATURE_FLAG_AI`` (503 when
off) and answering 404 where sharing is on, for a signed-in person and their own answers only (another person's reads
as missing). No trailing slashes, and never a 401 of their own.

``GET …/knowledge`` answers whether the answer can keep a fact, the joins its code made, the measures it worked out and
where a fact can go. ``POST …/fact/draft`` has the model word a fact from the person's reason in one call, and answers
nulls when AI is not set up; a draft the model was asked for writes a ``fact_draft`` record of what was sent once the
answer has gone, and answers its ``record_id``. ``POST …/fact`` and ``POST …/remember`` write a fact or a join as the
person (:mod:`knowledge`), its history naming the answer's question; a fact answers where it went in the semantic
panel's words and ``too_long`` when the ask reads less of it than is there, a fact its place holds already writes
nothing and answers ``kept``, and a join the service's check refuses is a 422 with its sentence. Each place the
knowledge read answers carries the texts kept there already, so the card can tell an assumption that is kept.

``POST …/metric`` keeps one of the answer's measures as a metric, named by the body: the definition is the one the
knowledge read offers for that task, never one the browser sends. A name another metric holds is a 409 and a metric
the model's own check refuses a 422, each with its sentence; a measure the model holds already writes nothing and
answers ``kept`` with that metric's name and description, or ``waiting`` while that metric waits for review. The
answer says whether it counts at once or waits, and a line for the form.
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
    """Where a fact can go; ``kept`` the texts there already: a table's or a column's facts, newest first, or the lines
    of a schema's instructions."""

    kind: Literal["column", "table", "schema"]
    table_id: int
    column: str | None = None
    label: str
    kept: list[str] = Field(default_factory=list)


Aggregate = Literal["sum", "mean", "min", "max", "count", "n_unique"]


class MeasureOut(BaseModel):
    """A measure the answer's code worked out: one aggregate of one column of a table, the name the code gave it, its
    words (``label``, "sum of amount") and the expression the model would hold. ``known`` names the model's metric
    that holds it and ``known_description`` is that metric's description; ``taken`` the names the metrics of the
    table's schema have."""

    table_id: int
    table: str
    column: str
    aggregate: Aggregate
    name: str
    label: str
    expression: str
    known: str | None = None
    known_description: str | None = None
    taken: list[str] = Field(default_factory=list)


class KnowledgeOut(BaseModel):
    can_save: bool
    why_not: str | None = None
    joins: list[JoinOut] = Field(default_factory=list)
    measures: list[MeasureOut] = Field(default_factory=list)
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
    """A fact the person words and places: one of a column's or a table's facts, or a line of a schema's instructions
    (named by a table in it). ``drafted`` when the words started as the model's draft."""

    kind: Literal["column", "table", "schema"]
    table_id: int = Field(ge=1)
    column: str | None = None
    text: str = Field(min_length=1, max_length=knowledge.TEXT_CHARS)
    drafted: bool = False


class RememberIn(BaseModel):
    index: int = Field(ge=0)


class MetricIn(BaseModel):
    """One of the answer's measures, named by its table, column and aggregate, and the name and description the
    person gives the metric."""

    table_id: int = Field(ge=1)
    column: str = Field(min_length=1)
    aggregate: Aggregate
    name: str = Field(min_length=1, max_length=knowledge.TEXT_CHARS)
    description: str | None = Field(default=None, max_length=knowledge.TEXT_CHARS)


class MetricSavedOut(BaseModel):
    """``accepted`` when the metric counts at once, ``waiting`` when it waits for review, ``kept`` when the model held
    the measure already as an accepted metric and nothing was written (one held that waits for review answers
    ``waiting``, also writing nothing); ``name`` and ``description`` are the metric's that holds it, ``line`` what the
    form says."""

    status: Literal["accepted", "waiting", "kept"]
    name: str
    description: str | None = None
    line: str


class SavedOut(BaseModel):
    """``accepted`` when it counts at once, ``waiting`` when it waits for review, ``kept`` when the fact was there
    already and nothing was written. ``label`` is the join, or for a fact where it went to follow "Saved" ("as a fact
    on table orders"), or "Already kept" ("on table orders"). ``too_long`` when the ask sends less of the fact than is
    there: a schema's instructions longer than it reads, or a fact longer than a description."""

    status: Literal["accepted", "waiting", "kept"]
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
        "measures": [_measure_out(m, k) for m in k.measures],
        "places": [asdict(p) for p in k.places],
    }


def _measure_out(m: knowledge.Measure, k: knowledge.Knowledge) -> dict[str, Any]:
    return {
        "table_id": m.table.id,
        "table": m.table.name,
        "column": m.column,
        "aggregate": m.aggregate,
        "name": m.name,
        "label": m.label,
        "expression": m.expression,
        "known": m.known,
        "known_description": m.known_description,
        "taken": sorted(set(k.metric_names.get(m.table.namespace_id, ()))),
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
    """Write the person's fact first at a place of their answer, as them, its history naming the answer's question:
    a table's or a column's facts (with the question and today's date), or a schema's instructions. A fact the place
    holds already writes nothing and answers ``kept``. 404 another person's answer or none · 422 a place the answer
    did not read, a blank text, or an answer that keeps no fact · 403 a schema the caller may not change."""
    with get_db_context() as db:
        service, k, found = _saveable(current_user, task_id, db)
        place = k.place(body.kind, body.table_id, body.column)
        if place is None:
            raise HTTPException(status_code=422, detail=knowledge.NOT_A_PLACE)
        text = " ".join(body.text.split())
        if not text:
            raise HTTPException(status_code=422, detail=knowledge.NO_TEXT)
        comment = knowledge.source_comment(found.question, body.drafted)
        status, too_long = knowledge.save_fact(service, k, place, text, question=found.question, comment=comment)
        where = knowledge.saved_where(k, place, kept=status == knowledge.KEPT)
    return {"status": status, "label": where, "too_long": too_long}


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


@router.post("/tasks/{task_id}/metric", response_model=MetricSavedOut)
@handle_catalog_exceptions()
def save_metric(task_id: str, body: MetricIn, current_user=Depends(get_current_active_user)) -> dict[str, Any]:
    """Propose one of the answer's measures as a metric, as the person, its history naming the answer's question.
    A measure the model holds already writes nothing and answers ``kept``, or ``waiting`` while the metric that holds
    it waits for review. 404 another person's answer or none · 409
    a name another metric of the model holds · 422 a measure the answer did not work out, a name with no letter to
    start it, or the model's own check refusing the metric · 403 a schema the caller may not change."""
    with get_db_context() as db:
        service, k, found = _saveable(current_user, task_id, db)
        measure = k.measure(body.table_id, body.column, body.aggregate)
        if measure is None:
            raise HTTPException(status_code=422, detail=knowledge.NOT_A_MEASURE)
        description = " ".join((body.description or "").split()) or None
        comment = knowledge.source_comment(found.question)
        held = measure.known is not None
        status, name = knowledge.save_metric(service, measure, body.name, description, comment=comment)
    return {
        "status": status,
        "name": name,
        "description": measure.known_description if held else description,
        "line": knowledge.metric_line(status, name, measure.table, held=held),
    }
