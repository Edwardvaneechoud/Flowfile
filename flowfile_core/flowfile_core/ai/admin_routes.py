"""Admin endpoint for the AI feature flag.

Mounted under ``/system`` in :mod:`flowfile_core.main` — **outside** the
``/ai/*`` router. The whole point of this endpoint is to flip the AI gate
on; if it lived under the gated router it would be blocked by the very
flag it's supposed to set.

Mutates one piece of state: ``flowfile_core.configs.settings.FEATURE_FLAG_AI``
(the ``MutableBool``), so :func:`flowfile_core.ai.feature_flag.is_ai_enabled`
sees the new value on its next call (live attribute lookup, no module reload
required). ``os.environ`` is deliberately left alone: the route runs on a
threadpool thread, and a ``setenv`` there races native code reading the
environment (Polars, Rust threads) and can segfault the process. The env var
is read once, when ``settings`` is imported.

Persistence across process restarts is **not** part of this endpoint's
contract — that requires writing the value to a config file the user owns
(``.env``), which we surface as a UI hint instead. ``persisted`` is
therefore always ``false`` in the response so the caller can distinguish
"flag is on for this process" from "flag will boot on after restart".
"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from flowfile_core.ai import policy, record
from flowfile_core.auth.jwt import get_current_admin_user
from flowfile_core.auth.models import User
from flowfile_core.auth.sharing import sharing_enabled
from flowfile_core.configs import settings as _settings
from flowfile_core.database.connection import get_db

router = APIRouter()


class FeatureFlagInput(BaseModel):
    """Request body for ``POST /system/feature_flags/ai``."""

    enabled: bool = Field(..., description="Target state for FEATURE_FLAG_AI in the running process.")


class FeatureFlagState(BaseModel):
    """Response shape for the AI feature-flag endpoints."""

    enabled: bool = Field(..., description="Live state of FEATURE_FLAG_AI in the running process.")
    persisted: bool = Field(
        ...,
        description=(
            "False when the value lives only in process memory; True would mean the change "
            "survives a restart. Always False here — restart-survival requires the user to "
            "set FEATURE_FLAG_AI in their .env."
        ),
    )


@router.post("/feature_flags/ai", response_model=FeatureFlagState, tags=["system"])
def set_ai_feature_flag(
    payload: FeatureFlagInput,
    _current_user: User = Depends(get_current_admin_user),
) -> FeatureFlagState:
    """Toggle the AI feature flag for the running process.

    Admin-only (``get_current_admin_user`` raises 403 for non-admin, 401
    for unauthenticated). The endpoint sits outside the gated ``/ai/*``
    router so it remains callable when the flag is off — that's the whole
    point: an admin uses this to turn AI on without touching the env / .env.

    Sets ``settings.FEATURE_FLAG_AI`` (the ``MutableBool``
    :func:`flowfile_core.ai.feature_flag.is_ai_enabled` reads on every
    call); ``os.environ`` is left untouched (see the module docstring).
    """
    _settings.FEATURE_FLAG_AI.set(payload.enabled)
    return FeatureFlagState(enabled=bool(_settings.FEATURE_FLAG_AI), persisted=False)


@router.get("/feature_flags/ai", response_model=FeatureFlagState, tags=["system"])
def get_ai_feature_flag(
    _current_user: User = Depends(get_current_admin_user),
) -> FeatureFlagState:
    """Read the live AI feature-flag state.

    Same admin-only auth as the POST so non-admin clients can't probe the
    flag through this surface. Returns ``persisted=False`` for the same
    reason :func:`set_ai_feature_flag` does — the value lives in process
    memory; cross-restart persistence is the env-var's job.
    """
    return FeatureFlagState(enabled=bool(_settings.FEATURE_FLAG_AI), persisted=False)


class PolicyState(BaseModel):
    """A server's AI policy as its administrator reads it: the rules, and who set them when it was not them
    (``set_by``; the policy cannot be changed here then, and ``note`` is what that one says about it)."""

    policy: policy.AiPolicy
    set_by: str | None = None
    note: policy.AiPolicyNote | None = None


def _held(db: Session) -> policy.Effective:
    held = policy.effective(db)
    if held is None:
        raise HTTPException(status_code=409, detail=policy.NO_POLICY_HERE)
    return held


@router.get("/ai_policy", response_model=PolicyState, tags=["system"])
def get_ai_policy(current_user: User = Depends(get_current_admin_user), db: Session = Depends(get_db)) -> PolicyState:
    """The AI policy this server is held to. Admin-only; 409 off a server with several users, which has none."""
    held = _held(db)
    return PolicyState(policy=held.policy, set_by=held.set_by, note=policy.note_for(held, current_user.id))


@router.put("/ai_policy", response_model=PolicyState, tags=["system"])
def put_ai_policy(
    body: policy.AiPolicy, current_user: User = Depends(get_current_admin_user), db: Session = Depends(get_db)
) -> PolicyState:
    """Keep ``body`` as this server's AI policy, whole. Admin-only; 409 off a server with several users, and 409 with
    one sentence when the server's extension sets the policy; 422 for a provider core does not know."""
    return PolicyState(policy=policy.save(db, body, current_user.id))


class ActivityOut(BaseModel):
    """AI requests on this server, newest first, whether older ones exist and how many are listed in all."""

    requests: list[dict[str, Any]]
    more: bool
    total: int = 0


@router.get("/ai_activity", response_model=ActivityOut, tags=["system"])
def get_ai_activity(
    limit: int = Query(default=record.LISTED, ge=1, le=200),
    before: str | None = Query(default=None, min_length=1, max_length=64),
    _current_user: User = Depends(get_current_admin_user),
) -> ActivityOut:
    """Which data AI read on this server, for whom, through which model: every person's requests with the level sent
    and each source by name. Never a person's words, an answer or a row. Admin-only; 409 off a server with several
    users, where a person's records are theirs alone."""
    if not sharing_enabled():
        raise HTTPException(status_code=409, detail="Only a server with several users has an AI activity list.")
    page = record.activity(limit=limit, before=before)
    return ActivityOut(requests=page.lines, more=page.more, total=page.total)
