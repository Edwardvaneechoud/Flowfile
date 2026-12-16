"""``POST /ai/generate_cron`` — natural language → cron expression.

Mounted under ``/ai``; auth + feature-flag gating come from the parent router.
Non-streaming JSON, and flow-independent (no ``flow_id``). The work happens in
:mod:`flowfile_core.ai.cron_nl`; this is the thin route surface that resolves the
provider (:func:`flowfile_core.ai.call.resolve`) and maps errors to HTTP status codes.
"""

from __future__ import annotations

from fastapi import APIRouter, BackgroundTasks, Depends
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from flowfile_core.ai import record
from flowfile_core.ai.call import resolve
from flowfile_core.ai.cron_nl import (
    DEFAULT_TIMEOUT_SECONDS,
    MAX_DESCRIPTION_LEN,
    SURFACE,
    CronGenerationResponse,
    generate_cron_expression,
)
from flowfile_core.ai.place_record import degraded, write_after
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.database.connection import get_db

router = APIRouter()


class GenerateCronRequest(BaseModel):
    description: str = Field(min_length=1, max_length=MAX_DESCRIPTION_LEN)
    provider: str | None = Field(default=None, min_length=1)  # None → first configured, else on-device
    model: str | None = None
    timeout: float = Field(default=DEFAULT_TIMEOUT_SECONDS, gt=0.0, le=15.0)


@router.post("/generate_cron", response_model=CronGenerationResponse, tags=["ai"])
async def generate_cron(
    body: GenerateCronRequest,
    background: BackgroundTasks,
    current_user=Depends(get_current_active_user),
    db: Session = Depends(get_db),
) -> CronGenerationResponse:
    """404 unknown provider · 409 ``AI_NOT_SET_UP`` · 422 bad body · 503 AI off.
    Soft failures (timeout, parse error, not a schedule) return 200 + degraded. ``record_id`` names the AI record,
    written once the answer has gone."""
    provider = resolve(db, current_user.id, provider=body.provider, model=body.model, surface=SURFACE)
    usage = record.Usage()
    response = await generate_cron_expression(
        body.description, provider=provider, user_id=current_user.id, timeout=body.timeout, usage=usage
    )
    response.record_id = write_after(
        background,
        owner_id=current_user.id,
        kind="cron",
        request={"description": body.description},
        provider=provider,
        sent=record.Sent(level="nothing", calls=["cron"] * usage["calls"]),
        usage=usage,
        failed=degraded(response.reason) if response.degraded else None,
        state={"cron_expression": response.cron_expression},
    )
    return response


__all__ = ["router"]
