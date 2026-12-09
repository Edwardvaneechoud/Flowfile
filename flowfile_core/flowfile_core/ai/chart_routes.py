"""``POST /ai/generate_chart``: natural language → a chart request for a catalog table.

Mounted under ``/ai`` (feature flag from the parent router). The table is read through a
``CatalogService`` built with the caller's ``AccessResolver``, so a table the caller may
not read is refused (403/404, as the catalog refuses it) before any model call. Provider
resolution is ``call.resolve``'s, with its 404 and 409 ``AI_NOT_SET_UP``. Both read the database in one
thread, on a session closed before the model call, so the call holds no connection and the
event loop does no database work. Everything after that is a 200: a provider failure, a
timeout or an answer that still fails after the retry comes back ``degraded`` with a stable
``reason`` (``chart_request.REASONS``). Never 401.

Each request writes one AI record (``ai/record.py``, kind ``chart``) once the provider is resolved, and answers its
id as ``record_id``. The record helpers here are the catalog AI places' own: a record that cannot be written is
logged and the answer still goes out.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, TypeVar

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from flowfile_core.ai import record
from flowfile_core.ai.call import resolve
from flowfile_core.ai.chart_profile import TableProfile, private_warning, profile_table, render_profile
from flowfile_core.ai.chart_request import (
    DEFAULT_TIMEOUT_SECONDS,
    MAX_PROMPT_LEN,
    MAX_TIMEOUT_SECONDS,
    SURFACE,
    ChartGenerationResponse,
    generate_chart,
    review_chart,
)
from flowfile_core.ai.data_rule import may_send_values
from flowfile_core.ai.record import Sent, Usage
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.database.connection import get_db_context

logger = logging.getLogger(__name__)

router = APIRouter()

AnswerT = TypeVar("AnswerT", bound=BaseModel)
Held = tuple[int, str] | None
_DECLINED = ("no_chart", "no_plan")
_FILTERS_HELD = (
    "The current chart's filters were not sent to the model, as data values are not shared; they are kept on the "
    "answer as they were."
)
_FILTERS_NOT_KEPT = "The current chart's filters do not fit the new chart, so they were left out."


def begin_record(user_id: int, kind: str, request: dict[str, Any], provider: Any, model: str | None = None) -> Held:
    """The request's AI record, written before the model is asked: its row id and the id the browser gets.

    ``None`` when it could not be written; that is logged and the request goes on without one.
    """
    try:
        with get_db_context() as db:
            row = record.create(
                db,
                owner_id=user_id,
                kind=kind,
                request=request,
                provider=getattr(provider, "name", None),
                model=model or getattr(provider, "model", None),
            )
            return row.id, row.task_uuid
    except Exception:  # noqa: BLE001
        logger.warning("The AI record of a %s request could not be written", kind, exc_info=True)
        return None


def finish_record(held: Held, *, outcome: str, state: dict[str, Any], sent: Sent, usage: Usage) -> str | None:
    """The record finished; answers the id the browser gets, ``None`` without a record or when it could not be
    finished (logged)."""
    if held is None:
        return None
    try:
        record.finish(held[0], outcome=outcome, state=state, sent=sent, usage=usage)
    except Exception:  # noqa: BLE001
        logger.warning("The AI record %s could not be finished", held[0], exc_info=True)
        return None
    return held[1]


def fail_record(held: Held, exc: BaseException) -> None:
    """The record closed as failed when the request raised; a failure to write that is logged."""
    if held is None:
        return
    try:
        record.fail(held[0], type(exc).__name__, str(exc)[:500])
    except Exception:  # noqa: BLE001
        logger.warning("The AI record %s could not be closed", held[0], exc_info=True)


def call_words(first: str, calls: int) -> list[str]:
    """One word per model call: ``first``, then ``repair`` for each round sent back."""
    return [first, *["repair"] * (calls - 1)] if calls > 0 else []


def outcome_of(result: Any) -> str:
    """A chart, plan or story answer as a record's outcome: answered, declined by the model, or failed."""
    if not result.degraded:
        return "answered"
    return "abstain" if result.reason in _DECLINED else "failed"


def table_source(name: str, columns: int, kept_back: int) -> dict[str, Any]:
    """A catalog table as a record's ``Sent`` lists it; statistics and example values are no sample rows."""
    return {"name": name, "kind": "table", "columns": columns, "rows_sampled": 0, "columns_kept_back": kept_back}


def profile_sent(profiles: list[TableProfile], calls: list[str]) -> Sent:
    """What the profiles sent: values when one carries a statistic or an example, else names, types and roles."""
    values = any(
        p.row_count is not None or any(c.non_null is not None or c.examples or c.values for c in p.columns)
        for p in profiles
    )
    return Sent(
        level="values" if values else "structure",
        sources=[table_source(p.table_name, len(p.columns), len(p.private_columns)) for p in profiles],
        calls=calls,
    )


class GenerateChartRequest(BaseModel):
    """Body for ``POST /ai/generate_chart``.

    ``current_chart`` is the chart on screen as a chart request; it is checked like a model
    answer, and one that fails is dropped with a warning rather than refused. ``send_values``
    is the user's choice, left out meaning no; the server's ``send_data_allowed`` can still
    withhold them.
    """

    table_id: int
    prompt: str = Field(min_length=1, max_length=MAX_PROMPT_LEN)
    current_chart: dict[str, Any] | None = None
    send_values: bool | None = None
    provider: str | None = Field(default=None, min_length=1)
    model: str | None = None
    timeout: float = Field(default=DEFAULT_TIMEOUT_SECONDS, gt=0.0, le=MAX_TIMEOUT_SECONDS)


def _readable_table(db: Session, user: Any, table_id: int):
    """The table as the catalog shows it to ``user``; 404 or 403 the way the catalog answers."""
    from flowfile_core.catalog import (
        CatalogService,
        NotAuthorizedError,
        SQLAlchemyCatalogRepository,
        TableNotFoundError,
    )
    from flowfile_core.catalog.access import AccessResolver

    service = CatalogService(SQLAlchemyCatalogRepository(db), access=AccessResolver(db, user))
    try:
        return service.get_table(table_id, getattr(user, "id", None))
    except TableNotFoundError as exc:
        raise HTTPException(status_code=404, detail="Catalog table not found") from exc
    except NotAuthorizedError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc


def _table_and_provider(user: Any, body: GenerateChartRequest):
    """The readable table and the provider, read on one session that is closed before the model call."""
    with get_db_context() as db:
        table = _readable_table(db, user, body.table_id)
        provider = resolve(db, user.id, provider=body.provider, model=body.model, surface=SURFACE)
    return table, provider


def answered_by(result: AnswerT, provider: Any) -> AnswerT:
    """The result stamped with the provider and model that answered it, for the builder's log."""
    return result.model_copy(update={"provider": provider.name, "model": getattr(provider, "model", None)})


def _profile_warning(problem: str) -> str:
    return (
        f"Column statistics and example values were not available ({problem}); "
        "the model saw the column names, types and roles only."
    )


def without_private_filters(chart: Any, profile: TableProfile) -> tuple[Any, list[str]]:
    """``chart`` (a chart request as sent) without its filters on columns kept from AI, whose values they carry."""
    kept = {c.name for c in profile.columns if c.private}
    filters = chart.get("filters") if isinstance(chart, dict) else None
    if not kept or not isinstance(filters, list):
        return chart, []
    dropped = [f for f in filters if isinstance(f, dict) and f.get("field") in kept]
    if not dropped:
        return chart, []
    names = ", ".join(f'"{n}"' for n in sorted({f["field"] for f in dropped}))
    return {**chart, "filters": [f for f in filters if f not in dropped] or None}, [
        f"The current chart's filters on {names} were not sent to the model: the column is kept from AI."
    ]


def without_filters(chart: Any) -> tuple[Any, list[Any]]:
    """``chart`` (a chart request as sent) without its filters, and the filters taken out: with data values off a
    filter's values stay here."""
    filters = chart.get("filters") if isinstance(chart, dict) else None
    if not isinstance(filters, list) or not filters:
        return chart, []
    return {**chart, "filters": None}, filters


def with_filters(result: ChartGenerationResponse, filters: list[Any], columns: list[Any]) -> ChartGenerationResponse:
    """The answer with the chart's own filters put back, and the model's filters on other columns beside them; when
    they no longer fit the answer it is left as the model wrote it, with a warning."""
    if result.chart is None or not filters:
        return result
    named = {f.get("field") for f in filters if isinstance(f, dict)}
    own = [f.model_dump(mode="json") for f in result.chart.filters or [] if f.field not in named]
    chart, _problems = review_chart({**result.chart.model_dump(mode="json"), "filters": [*filters, *own]}, columns)
    if chart is None:
        return result.model_copy(update={"warnings": [*result.warnings, _FILTERS_NOT_KEPT]})
    return result.model_copy(update={"chart": chart})


def profile_warnings(profile: TableProfile) -> list[str]:
    """The warnings a profile adds to a response: statistics that fell back, columns kept from AI."""
    out = [] if profile.complete else [_profile_warning(profile.problem or "unknown error")]
    private = private_warning(profile)
    return [*out, private] if private else out


@router.post("/generate_chart", response_model=ChartGenerationResponse, tags=["ai"])
async def generate_chart_route(
    body: GenerateChartRequest,
    current_user=Depends(get_current_active_user),
) -> ChartGenerationResponse:
    """404 unknown provider or table · 403 table not readable · 409 no provider · 503 AI off.

    Soft failures (timeout, provider error, unusable answer) return 200 + ``degraded``.
    """
    table, provider = await asyncio.to_thread(_table_and_provider, current_user, body)
    asked = {"prompt": body.prompt, "table_id": body.table_id}
    held = await asyncio.to_thread(begin_record, current_user.id, "chart", asked, provider)
    usage = Usage()
    try:
        share_values = may_send_values(body.send_values)
        profile = await profile_table(table, current_user, share_values=share_values)
        warnings = profile_warnings(profile)
        kept_filters: list[Any] = []
        if share_values:
            current_chart, dropped = without_private_filters(body.current_chart, profile)
        else:
            current_chart, kept_filters = without_filters(body.current_chart)
            dropped = [_FILTERS_HELD] if kept_filters else []
        warnings += dropped
        result = await generate_chart(
            prompt=body.prompt,
            columns=profile.column_infos(),
            profile_text=render_profile(profile),
            provider=provider,
            user_id=current_user.id,
            current_chart=current_chart,
            warnings=warnings,
            timeout=body.timeout,
            usage=usage,
        )
        result = with_filters(result, kept_filters, profile.column_infos())
    except Exception as exc:
        await asyncio.to_thread(fail_record, held, exc)
        raise
    state = {
        "reason": result.reason,
        "attempts": result.attempts,
        "answer": result.model_dump(mode="json", include={"chart", "title", "explanation"}),
    }
    sent = profile_sent([profile], call_words("chart", usage["calls"]))
    result.record_id = await asyncio.to_thread(
        finish_record, held, outcome=outcome_of(result), state=state, sent=sent, usage=usage
    )
    return answered_by(result, provider)


__all__ = [
    "router",
    "GenerateChartRequest",
    "answered_by",
    "begin_record",
    "call_words",
    "fail_record",
    "finish_record",
    "outcome_of",
    "profile_sent",
    "profile_warnings",
    "table_source",
    "without_private_filters",
]
