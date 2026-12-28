"""The AI dashboard builder's two routes, around the existing ``POST /ai/generate_chart``.

``POST /ai/plan_dashboard`` turns a question over several catalog tables into a plan (a title,
KPIs, and the charts to build with what each tests). The browser has each chart built through
``/ai/generate_chart``, then ``POST /ai/dashboard_story`` reads what the built charts return
and writes the page from it.

Mounted under ``/ai`` (feature flag from the parent router). Every selected table is read
through a ``CatalogService`` built with the caller's ``AccessResolver`` before any model call,
so one the caller may not read refuses the request (403/404, as the catalog refuses it).
Provider resolution is ``call.resolve``'s on the ``dashboard`` surface, with its 404 and 409 ``AI_NOT_SET_UP``.
The tables, the provider and what is kept from AI are read in threads, on sessions closed before the model call.
Everything after that is a 200: a failure comes back ``degraded`` with a stable ``reason``. Never 401.

Data values reach the model only when the request's ``send_values`` and the server's
``send_data_allowed`` both allow it; otherwise the story route runs no evidence query at all.
Each request writes one AI record (kinds ``dashboard_plan`` and ``dashboard_story``) and answers its id as
``record_id``.
"""

from __future__ import annotations

import asyncio
from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from flowfile_core.ai.call import resolve
from flowfile_core.ai.chart_profile import TableProfile, profile_table, render_profile
from flowfile_core.ai.chart_request import MAX_PROMPT_LEN
from flowfile_core.ai.chart_routes import (
    _readable_table,
    answered_by,
    begin_record,
    call_words,
    fail_record,
    finish_record,
    outcome_of,
    profile_sent,
    profile_warnings,
    table_source,
)
from flowfile_core.ai.dashboard_plan import (
    DEFAULT_TIMEOUT_SECONDS,
    MAX_CHECKS,
    MAX_KPIS,
    MAX_SOURCES,
    MAX_TIMEOUT_SECONDS,
    SURFACE,
    DashboardPlanResponse,
    PlannedKpi,
    PlanSource,
    plan_dashboard,
    source_keys,
)
from flowfile_core.ai.dashboard_story import (
    DashboardStoryResponse,
    StoryChart,
    StoryFailure,
    gather_evidence,
    keep_private,
    withheld_evidence,
    write_story,
)
from flowfile_core.ai.data_rule import may_send_values
from flowfile_core.ai.record import Sent, Usage
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.catalog.semantic.confidentiality import read_withheld
from flowfile_core.database.connection import get_db_context

router = APIRouter()


class PlanDashboardRequest(BaseModel):
    """Body for ``POST /ai/plan_dashboard``. ``send_values`` is the user's choice, left out meaning no; the server
    can still withhold."""

    table_ids: list[int] = Field(min_length=1, max_length=MAX_SOURCES)
    prompt: str = Field(min_length=1, max_length=MAX_PROMPT_LEN)
    send_values: bool | None = None
    provider: str | None = Field(default=None, min_length=1)
    model: str | None = None
    timeout: float = Field(default=DEFAULT_TIMEOUT_SECONDS, gt=0.0, le=MAX_TIMEOUT_SECONDS)


def _readable_tables(db: Session, user: Any, table_ids: list[int]) -> list[Any]:
    """Each distinct table as the catalog shows it to ``user``, in request order; 404 or 403 on the first refused."""
    return [_readable_table(db, user, table_id) for table_id in dict.fromkeys(table_ids)]


def _tables_and_provider(user: Any, body: PlanDashboardRequest | DashboardStoryRequest) -> tuple[list[Any], Any]:
    """The readable tables and the provider, read on one session that is closed before the model call."""
    with get_db_context() as db:
        tables = _readable_tables(db, user, body.table_ids)
        provider = resolve(db, user.id, provider=body.provider, model=body.model, surface=SURFACE)
    return tables, provider


def _withheld(table_ids: list[int], user_id: int | None) -> Any:
    with get_db_context() as db:
        return read_withheld(db, table_ids, user_id)


async def _profiles(tables: list[Any], user: Any, share_values: bool) -> tuple[list[TableProfile], list[str]]:
    profiles = await asyncio.gather(*(profile_table(t, user, share_values=share_values) for t in tables))
    warnings = [f'"{p.table_name}": ' + w for p in profiles for w in profile_warnings(p)]
    return list(profiles), warnings


def plan_sources(profiles: list[TableProfile]) -> list[PlanSource]:
    keys = source_keys([p.table_name for p in profiles])
    return [
        PlanSource(key=key, table_id=p.table_id, columns=tuple(p.column_infos()), profile_text=render_profile(p))
        for key, p in zip(keys, profiles, strict=True)
    ]


@router.post("/plan_dashboard", response_model=DashboardPlanResponse, tags=["ai"])
async def plan_dashboard_route(
    body: PlanDashboardRequest,
    current_user=Depends(get_current_active_user),
) -> DashboardPlanResponse:
    """404 unknown provider or table · 403 table not readable · 409 no provider · 503 AI off.

    Soft failures (timeout, provider error, unusable answer) return 200 + ``degraded``.
    """
    tables, provider = await asyncio.to_thread(_tables_and_provider, current_user, body)
    asked = {"prompt": body.prompt, "table_ids": body.table_ids}
    held = await asyncio.to_thread(begin_record, current_user.id, "dashboard_plan", asked, provider)
    usage = Usage()
    try:
        share_values = may_send_values(body.send_values, provider)
        profiles, warnings = await _profiles(tables, current_user, share_values)
        result = await plan_dashboard(
            prompt=body.prompt,
            sources=plan_sources(profiles),
            provider=provider,
            user_id=current_user.id,
            warnings=warnings,
            timeout=body.timeout,
            usage=usage,
        )
    except Exception as exc:
        await asyncio.to_thread(fail_record, held, exc)
        raise
    state = {
        "reason": result.reason,
        "attempts": result.attempts,
        "answer": result.model_dump(mode="json", include={"plan", "explanation"}),
    }
    sent = profile_sent(profiles, call_words("plan", usage["calls"]))
    result.record_id = await asyncio.to_thread(
        finish_record, held, outcome=outcome_of(result), state=state, sent=sent, usage=usage
    )
    return answered_by(result, provider)


class DashboardStoryRequest(BaseModel):
    """Body for ``POST /ai/dashboard_story``: the question, the plan's KPIs and the charts that were built.

    Each chart carries the query its tile runs (``payload``); with ``send_values`` off the browser
    sends none and core reads nothing.
    """

    table_ids: list[int] = Field(min_length=1, max_length=MAX_SOURCES)
    prompt: str = Field(min_length=1, max_length=MAX_PROMPT_LEN)
    title: str | None = Field(default=None, max_length=120)
    kpis: list[PlannedKpi] = Field(default_factory=list, max_length=MAX_KPIS)
    charts: list[StoryChart] = Field(default_factory=list, max_length=MAX_CHECKS)
    failed: list[StoryFailure] = Field(default_factory=list, max_length=MAX_CHECKS)
    send_values: bool | None = None
    provider: str | None = Field(default=None, min_length=1)
    model: str | None = None
    timeout: float = Field(default=DEFAULT_TIMEOUT_SECONDS, gt=0.0, le=MAX_TIMEOUT_SECONDS)


def _require_consistent(body: DashboardStoryRequest) -> None:
    """422 when an item names a table outside ``table_ids`` or two charts share an id."""
    selected = set(body.table_ids)
    strays = sorted({item.table_id for item in (*body.kpis, *body.charts)} - selected)
    if strays:
        raise HTTPException(status_code=422, detail=f"Items name tables that are not selected: {strays}")
    for items, what in ((body.charts, "charts"), (body.kpis, "kpis")):
        ids = [item.id for item in items]
        if len(set(ids)) != len(ids):
            raise HTTPException(status_code=422, detail=f"Two {what} share an id.")


@router.post("/dashboard_story", response_model=DashboardStoryResponse, tags=["ai"])
async def dashboard_story_route(
    body: DashboardStoryRequest,
    current_user=Depends(get_current_active_user),
) -> DashboardStoryResponse:
    """404 unknown provider or table · 403 table not readable · 409 no provider · 422 · 503 AI off.

    Soft failures (timeout, provider error, unusable answer) return 200 + ``degraded``.
    """
    _require_consistent(body)
    tables, provider = await asyncio.to_thread(_tables_and_provider, current_user, body)
    asked = {"prompt": body.prompt, "table_ids": body.table_ids, "title": body.title}
    held = await asyncio.to_thread(begin_record, current_user.id, "dashboard_story", asked, provider)
    usage = Usage()
    try:
        by_id = {t.id: t for t in tables}
        keys = dict(zip(by_id, source_keys([t.name for t in tables]), strict=True))
        withheld = await asyncio.to_thread(_withheld, list(by_id), current_user.id)
        measuring = may_send_values(body.send_values, provider) and bool(body.charts)
        private = keep_private(tables=by_id, withheld=withheld, kpis=body.kpis, charts=body.charts, measuring=measuring)
        if measuring:
            evidence = await gather_evidence(tables=by_id, user=current_user, kpis=private.kpis, charts=private.charts)
            evidence = [*evidence, *private.evidence]
        else:
            evidence = withheld_evidence(body.kpis, body.charts)
        result = await write_story(
            prompt=body.prompt,
            title=body.title,
            kpis=body.kpis,
            charts=private.shown_charts,
            failed=body.failed,
            sources=keys,
            evidence=evidence,
            provider=provider,
            user_id=current_user.id,
            warnings=private.warnings,
            timeout=body.timeout,
            usage=usage,
        )
    except Exception as exc:
        await asyncio.to_thread(fail_record, held, exc)
        raise
    state = {
        "reason": result.reason,
        "attempts": result.attempts,
        "grounded": result.grounded,
        "answer": result.model_dump(mode="json", include={"story"}),
    }
    columns = {t.id: [c.name for c in (t.schema_columns or [])] for t in tables}
    sent = Sent(
        level="values" if result.grounded else "structure",
        sources=[table_source(t.name, len(columns[t.id]), len(withheld.names(t.id, columns[t.id]))) for t in tables],
        calls=call_words("story", usage["calls"]),
    )
    result.record_id = await asyncio.to_thread(
        finish_record, held, outcome=outcome_of(result), state=state, sent=sent, usage=usage
    )
    return answered_by(result, provider)


__all__ = ["router", "DashboardStoryRequest", "PlanDashboardRequest"]
