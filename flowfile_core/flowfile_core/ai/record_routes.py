"""``/ai/records``: the caller's verdict on one of their own AI records, and forgetting one, behind ``FEATURE_FLAG_AI``
(503 when off).

A signed-in person judges or deletes only their own rows, in every mode; another person's row answers 404 like a
missing one. No trailing slashes, and never a 401 of their own.
"""

from __future__ import annotations

import asyncio
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Response
from pydantic import BaseModel, Field, field_validator

from flowfile_core.ai import record
from flowfile_core.ai.feature_flag import require_ai_enabled
from flowfile_core.auth.jwt import get_current_active_user

router = APIRouter(dependencies=[Depends(require_ai_enabled)])


class VerdictIn(BaseModel):
    """Right or not right, with an optional note; ``null`` takes the verdict back."""

    verdict: str | None
    note: str | None = Field(default=None, max_length=1000)

    @field_validator("verdict")
    @classmethod
    def _known(cls, value: str | None) -> str | None:
        if value is not None and value not in record.VERDICTS:
            raise ValueError(f"verdict is one of {list(record.VERDICTS)}, or null")
        return value


class VerdictOut(BaseModel):
    """A person's verdict on a record, with its note and when it was given."""

    verdict: str
    note: str | None = None
    at: str | None = None


class RecordLine(BaseModel):
    """One record, the part every place has."""

    id: str
    kind: str
    status: str
    outcome: str | None = None
    provider: str | None = None
    model: str | None = None
    verdict: VerdictOut | None = None
    created_at: str | None = None


class RecordOut(RecordLine):
    """A record as its owner reads it. ``sent`` is :class:`record.Sent`'s shape and ``usage`` :class:`record.Usage`'s;
    a row written before they were one shape keeps its own."""

    request: dict[str, Any] = Field(default_factory=dict)
    sent: dict[str, Any] | None = None
    usage: dict[str, int] | None = None
    flow_id: int | None = None
    diff_id: str | None = None
    change: dict[str, Any] | None = None
    error_code: str | None = None
    error_message: str | None = None
    finished_at: str | None = None


@router.post("/records/{record_id}/verdict", response_model=RecordOut | None)
async def give_verdict(
    record_id: str, body: VerdictIn, current_user=Depends(get_current_active_user)
) -> dict[str, Any] | None:
    """Keep the caller's verdict on their record, or take it back; 404 no such record of theirs · 409 not finished.

    Answers the record, or ``null`` when taking the verdict back left it past the expiry an unjudged row has.
    """
    kept = await asyncio.to_thread(record.set_verdict, current_user.id, record_id, body.verdict, body.note)
    if kept is None:
        raise HTTPException(status_code=404, detail="Record not found")
    if not kept:
        raise HTTPException(status_code=409, detail="This is not finished yet.")
    return await asyncio.to_thread(record.read, current_user.id, record_id)


@router.delete("/records/{record_id}", status_code=204)
async def forget_record(record_id: str, current_user=Depends(get_current_active_user)) -> Response:
    """Delete the caller's record and the flow kept with it; 404 no such record of theirs."""
    if not await asyncio.to_thread(record.forget, current_user.id, record_id):
        raise HTTPException(status_code=404, detail="Record not found")
    return Response(status_code=204)
