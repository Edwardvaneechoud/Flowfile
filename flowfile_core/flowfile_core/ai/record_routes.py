"""``/ai/records``: the caller's own AI records and their verdicts, behind ``FEATURE_FLAG_AI`` (503 when off).

A signed-in person reads and judges only their own rows, in every mode; another person's row answers 404 like a
missing one. No trailing slashes, and never a 401 of their own.
"""

from __future__ import annotations

import asyncio
from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field, field_validator

from flowfile_core.ai import record
from flowfile_core.ai.feature_flag import require_ai_enabled
from flowfile_core.auth.jwt import get_current_active_user

router = APIRouter(dependencies=[Depends(require_ai_enabled)])


class VerdictIn(BaseModel):
    """Right or not right, with an optional note."""

    verdict: str
    note: str | None = Field(default=None, max_length=1000)

    @field_validator("verdict")
    @classmethod
    def _known(cls, value: str) -> str:
        if value not in record.VERDICTS:
            raise ValueError(f"verdict is one of {list(record.VERDICTS)}")
        return value


@router.get("/records")
async def list_records(current_user=Depends(get_current_active_user)) -> list[dict[str, Any]]:
    """The caller's own records, newest first."""
    return await asyncio.to_thread(record.list_own, current_user.id)


@router.get("/records/{record_id}")
async def read_record(record_id: str, current_user=Depends(get_current_active_user)) -> dict[str, Any]:
    """The caller's own record; another person's answers 404."""
    found = await asyncio.to_thread(record.read, current_user.id, record_id)
    if found is None:
        raise HTTPException(status_code=404, detail="Record not found")
    return found


@router.post("/records/{record_id}/verdict")
async def give_verdict(
    record_id: str, body: VerdictIn, current_user=Depends(get_current_active_user)
) -> dict[str, Any]:
    """Keep the caller's verdict on their record; 404 no such record of theirs · 409 not finished."""
    kept = await asyncio.to_thread(record.set_verdict, current_user.id, record_id, body.verdict, body.note)
    if kept is None:
        raise HTTPException(status_code=404, detail="Record not found")
    if not kept:
        raise HTTPException(status_code=409, detail="This is not finished yet.")
    return await asyncio.to_thread(record.read, current_user.id, record_id)
