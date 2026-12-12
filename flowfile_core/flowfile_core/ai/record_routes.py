"""``/ai/records``: the caller's own AI records, listed and read one at a time, their verdict on one, and forgetting
one, behind ``FEATURE_FLAG_AI`` (503 when off).

A signed-in person lists, reads, judges or deletes only their own rows, in every mode; another person's row answers
404 like a missing one. Where sharing is on no record is written and the list is empty. No trailing slashes, and never
a 401 of their own.
"""

from __future__ import annotations

import asyncio
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Response
from pydantic import BaseModel, Field, field_validator

from flowfile_core.ai import record
from flowfile_core.ai.feature_flag import require_ai_enabled
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.auth.sharing import sharing_enabled

router = APIRouter(dependencies=[Depends(require_ai_enabled)])

LISTED_KINDS: tuple[str, ...] = ("ask", "profile", "agent", "simple_build", "paste_flow", "fix_run")
"""What ``GET /ai/records`` lists: answers, profiles and the places that change a flow."""
MAX_LISTED = 200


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
    """One record as a list shows it (:func:`record.line_of`). ``question`` is the person's own words; ``sentence``
    and ``message`` an answer's or a profile's, else ``None``; ``op_count`` how many operations a flow change staged;
    ``steps`` ``{added, changed, removed}`` of a staged change, by node type name; ``change`` ``{action, at}`` once the
    change was accepted or rejected. A part the record did not keep is ``None``."""

    id: str
    kind: str
    status: str
    outcome: str | None = None
    question: str | None = None
    sentence: str | None = None
    message: str | None = None
    flow_id: int | None = None
    flow_name: str | None = None
    op_count: int | None = None
    steps: dict[str, Any] | None = None
    change: dict[str, Any] | None = None
    verdict: VerdictOut | None = None
    provider: str | None = None
    model: str | None = None
    created_at: str | None = None


class RecordsOut(BaseModel):
    """A page of the caller's records, newest first; ``more`` says whether older ones exist."""

    records: list[RecordLine]
    more: bool


class RecordOut(RecordLine):
    """A record as its owner reads it. ``sent`` is :class:`record.Sent`'s shape and ``usage`` :class:`record.Usage`'s;
    a row written before they were one shape keeps its own."""

    request: dict[str, Any] = Field(default_factory=dict)
    sent: dict[str, Any] | None = None
    usage: dict[str, int] | None = None
    diff_id: str | None = None
    error_code: str | None = None
    error_message: str | None = None
    finished_at: str | None = None


@router.get("/records", response_model=RecordsOut)
async def list_records(
    limit: int = Query(default=record.LISTED, ge=1, le=MAX_LISTED),
    before: str | None = Query(default=None, min_length=1, max_length=64),
    current_user=Depends(get_current_active_user),
) -> dict[str, Any]:
    """The caller's own answers, profiles and flow changes, newest first; with ``before``, only those older than that
    record (one not theirs lists nothing). Empty where sharing is on."""
    if sharing_enabled():
        return {"records": [], "more": False}
    lines, more = await asyncio.to_thread(record.listed, current_user.id, LISTED_KINDS, limit=limit, before=before)
    return {"records": lines, "more": more}


@router.get("/records/{record_id}", response_model=RecordOut)
async def read_record(record_id: str, current_user=Depends(get_current_active_user)) -> dict[str, Any]:
    """The caller's record; 404 no such record of theirs."""
    found = await asyncio.to_thread(record.read, current_user.id, record_id)
    if found is None:
        raise HTTPException(status_code=404, detail="Record not found")
    return found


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
