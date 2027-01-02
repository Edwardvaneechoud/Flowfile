"""A server's AI policy: which providers and models may answer, whose key pays, whether data values go, and who may
use AI at all.

Only where sharing is on. A desktop has no policy and :func:`effective` answers ``None`` there, so nothing changes.
The policy is the one the server's extension answers (``ai_policy``, e.g. a controller that governs many servers),
else the row an administrator saved, else one that narrows nothing. :func:`effective` is read on every AI request, so
the saved row is kept for :data:`KEPT_SECONDS` in this process; :func:`save` drops what is kept.

What holds a request to it: :func:`require_ai_allowed` (who may use AI; a dependency beside ``require_ai_enabled``),
``ai/call.py::resolve`` (the provider and the model, through :func:`refusal` and :func:`model_for`),
``ai/byok.py::get_configured_provider`` (whose key, through :func:`personal_keys`) and
``ai/feature_flag.py::send_data_allowed`` (data values, through :func:`sends_values`). An administrator is held to the
providers, the models and the data rule like everyone, and is never refused AI as a whole.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from dataclasses import dataclass
from typing import Annotated, Any, Literal

from fastapi import Depends, HTTPException
from pydantic import BaseModel, Field, StringConstraints, ValidationError, field_validator
from sqlalchemy.orm import Session

from flowfile_core import extension_note
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.auth.sharing import sharing_enabled, user_group_ids
from flowfile_core.database.connection import get_db, get_db_context
from flowfile_core.database.models import AiServerPolicy
from flowfile_core.extension_note import NoteLink, NoteText
from shared import server_extension

logger = logging.getLogger(__name__)

KEPT_SECONDS = 2.0
LOCAL = "local"
NOT_ALLOWED = "An administrator has not given you access to AI on this server."
PERSONAL_KEYS_OFF = "This server uses the providers its administrator set up; a key of your own is not used here."
SET_ELSEWHERE = "This server's AI policy is set by {who} and cannot be changed here."
NO_POLICY_HERE = "Only a server with several users has an AI policy."


class AiPolicy(BaseModel):
    """The rules. ``providers``: the providers that may answer (``local`` is the on-device model), ``None`` for any.
    ``models``: per provider, the models that may answer; a provider without an entry, or with an empty one, answers
    with any. ``personal_keys``: whether a person's own provider key is used. ``send_values``: whether data values
    may be sent to a model. ``groups``: the user groups whose members may use AI, ``None`` for everyone."""

    providers: list[str] | None = None
    models: dict[str, list[str]] = Field(default_factory=dict)
    personal_keys: bool = True
    send_values: bool = True
    groups: list[int] | None = None

    @field_validator("providers")
    @classmethod
    def _known_providers(cls, names: list[str] | None) -> list[str] | None:
        if names is None:
            return None
        from flowfile_core.ai.providers import resolvable_provider_names

        known = set(resolvable_provider_names())
        unknown = sorted(set(names) - known)
        if unknown:
            raise ValueError(f"Unknown provider {unknown[0]!r}; the providers are {sorted(known)}")
        return list(dict.fromkeys(names))

    @field_validator("models")
    @classmethod
    def _named_models(cls, models: dict[str, list[str]]) -> dict[str, list[str]]:
        kept = {name: list(dict.fromkeys(m.strip() for m in listed if m.strip())) for name, listed in models.items()}
        return {name: listed for name, listed in kept.items() if listed}


@dataclass(frozen=True)
class Effective:
    """The policy that holds now and who set it: ``None`` for this server's administrator, else the extension's
    word for itself."""

    policy: AiPolicy
    set_by: str | None = None


class AiPolicyNote(BaseModel):
    """What an extension says about the policy it sets. ``title`` is how AI stands on this server now, ``note`` who
    decides and what to do next, ``tone`` ``warning`` where nobody is answered until the reader does something."""

    title: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=120)]
    note: NoteText
    tone: Literal["info", "warning"] = "info"
    link: NoteLink | None = None


_lock = threading.Lock()
_kept: tuple[float, AiPolicy] | None = None


def _from_extension() -> Effective | None:
    answered = server_extension.call("ai_policy")
    if answered is None:
        return None
    who = server_extension.word("ai_policy_set_by", "this server's controller")
    try:
        return Effective(AiPolicy.model_validate(answered), who)
    except ValidationError:
        # a policy that cannot be read narrows everything rather than nothing
        logger.exception("The server extension's AI policy could not be read; no provider may answer")
        return Effective(AiPolicy(providers=[], personal_keys=False, send_values=False), who)


def _stored(db: Session) -> AiPolicy | None:
    row = db.get(AiServerPolicy, 1)
    if row is None:
        return None
    try:
        return AiPolicy.model_validate(json.loads(row.policy_json))
    except (ValueError, ValidationError):
        logger.exception("The saved AI policy could not be read; no provider may answer")
        return AiPolicy(providers=[], personal_keys=False, send_values=False)


def effective(db: Session | None = None) -> Effective | None:
    """The policy that holds for a request made now; ``None`` where sharing is off."""
    global _kept
    if not sharing_enabled():
        return None
    extension = _from_extension()
    if extension is not None:
        return extension
    with _lock:
        if _kept is not None and time.monotonic() - _kept[0] < KEPT_SECONDS:
            return Effective(_kept[1])
    if db is not None:
        policy = _stored(db)
    else:
        with get_db_context() as own:
            policy = _stored(own)
    policy = policy or AiPolicy()
    with _lock:
        _kept = (time.monotonic(), policy)
    return Effective(policy)


def forget() -> None:
    """Drop the policy kept in this process, so the next request reads the row again."""
    global _kept
    with _lock:
        _kept = None


def save(db: Session, policy: AiPolicy, user_id: int) -> AiPolicy:
    """Keep ``policy`` as this server's; refused where sharing is off (409) or an extension sets the policy (409)."""
    if not sharing_enabled():
        raise HTTPException(status_code=409, detail=NO_POLICY_HERE)
    extension = _from_extension()
    if extension is not None:
        raise HTTPException(status_code=409, detail=SET_ELSEWHERE.format(who=extension.set_by))
    row = db.get(AiServerPolicy, 1)
    if row is None:
        row = AiServerPolicy(id=1, policy_json="{}")
        db.add(row)
    row.policy_json = policy.model_dump_json()
    row.updated_by = user_id
    db.commit()
    forget()
    return policy


def note_for(held: Effective, user_id: int) -> AiPolicyNote | None:
    """The extension's note to ``user_id`` on the policy it set; ``None`` where an administrator sets the policy."""
    return extension_note.ask("ai_policy_note", AiPolicyNote, user_id) if held.set_by is not None else None


def provider_allowed(name: str, db: Session | None = None) -> bool:
    held = effective(db)
    return held is None or held.policy.providers is None or name in held.policy.providers


def allowed_models(name: str, db: Session | None = None) -> list[str]:
    """The models ``name`` may answer with; empty when it may answer with any."""
    held = effective(db)
    return [] if held is None else list(held.policy.models.get(name, ()))


def model_for(name: str, model: str | None, db: Session | None = None) -> str | None:
    """The model a request that named none answers with: ``model`` when it is allowed, else the first the policy
    lists for the provider."""
    listed = allowed_models(name, db)
    return model if not listed or model in listed else listed[0]


def refusal(name: str, model: str | None, db: Session | None = None) -> str | None:
    """Why ``model`` of provider ``name`` may not answer here, in one sentence, or ``None``."""
    shown = {LOCAL: "the on-device model"}
    if not provider_allowed(name, db):
        held = effective(db)
        allowed = [shown.get(p, p) for p in (held.policy.providers if held else None) or ()]
        return f"This server does not allow {shown.get(name, name)}." + (
            f" It allows: {', '.join(allowed)}." if allowed else ""
        )
    listed = allowed_models(name, db)
    if listed and model is not None and model not in listed:
        return f"This server does not allow the model {model} ({name}). It allows: {', '.join(listed)}."
    return None


def personal_keys(user: Any = None, db: Session | None = None) -> bool:
    """Whether a person's own provider key is used here. An administrator's is: theirs is how a server's is set."""
    held = effective(db)
    return held is None or held.policy.personal_keys or bool(getattr(user, "is_admin", False))


def sends_values() -> bool:
    """Whether the policy lets data values go to a model; true where there is none."""
    try:
        held = effective()
    except Exception:  # noqa: BLE001
        logger.exception("The AI policy could not be read; no data values are sent")
        return False
    return held is None or held.policy.send_values


def may_use(db: Session, user: Any) -> bool:
    """Whether ``user`` may use AI here: everyone where no groups are named, else their members and administrators."""
    held = effective(db)
    if held is None or held.policy.groups is None or getattr(user, "is_admin", False):
        return True
    return bool(set(held.policy.groups) & set(user_group_ids(db, user.id)))


def require_ai_allowed(current_user=Depends(get_current_active_user), db: Session = Depends(get_db)) -> None:
    """The dependency beside ``require_ai_enabled``: 403 with one sentence for a person the policy leaves out."""
    if not may_use(db, current_user):
        raise HTTPException(status_code=403, detail=NOT_ALLOWED)


__all__ = [
    "AiPolicy",
    "AiPolicyNote",
    "Effective",
    "NOT_ALLOWED",
    "PERSONAL_KEYS_OFF",
    "allowed_models",
    "effective",
    "forget",
    "may_use",
    "model_for",
    "note_for",
    "personal_keys",
    "provider_allowed",
    "refusal",
    "require_ai_allowed",
    "save",
    "sends_values",
]
