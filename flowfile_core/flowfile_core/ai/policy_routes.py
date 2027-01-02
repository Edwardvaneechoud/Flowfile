"""``GET /ai/policy``: the server's AI policy as the caller is held to it, behind ``FEATURE_FLAG_AI`` only, so a
person the policy leaves out can still read that it does."""

from __future__ import annotations

from fastapi import APIRouter, Depends
from pydantic import BaseModel
from sqlalchemy.orm import Session

from flowfile_core.ai import policy
from flowfile_core.ai.feature_flag import require_ai_enabled, send_data_allowed
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.database.connection import get_db

router = APIRouter(dependencies=[Depends(require_ai_enabled)])


class MyPolicy(BaseModel):
    """``applies`` is false off a server with several users, where the rest says nothing is narrowed. ``may_use``:
    whether the caller may use AI here. ``personal_keys``: whether a key of their own is used. ``send_values``:
    whether data values may go to a model at all here (the server's switch and its policy). ``set_by``: who sets the
    policy when it is not this server's administrator, and ``note`` what that one says about it to the caller."""

    applies: bool
    may_use: bool = True
    personal_keys: bool = True
    send_values: bool = True
    providers: list[str] | None = None
    models: dict[str, list[str]] = {}
    set_by: str | None = None
    note: policy.AiPolicyNote | None = None


@router.get("/policy", response_model=MyPolicy, tags=["ai"])
def my_policy(current_user=Depends(get_current_active_user), db: Session = Depends(get_db)) -> MyPolicy:
    held = policy.effective(db)
    if held is None:
        return MyPolicy(applies=False, send_values=send_data_allowed())
    return MyPolicy(
        applies=True,
        may_use=policy.may_use(db, current_user),
        personal_keys=policy.personal_keys(current_user, db),
        send_values=send_data_allowed(),
        providers=held.policy.providers,
        models=held.policy.models,
        set_by=held.set_by,
        note=policy.note_for(held, current_user.id),
    )


__all__ = ["router"]
