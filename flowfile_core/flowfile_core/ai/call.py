"""How every AI place picks its model and asks it.

:func:`resolve` is the one rule for the provider and the model. :func:`ask_model` is the one call: under the
rate-limit scheduler (``FLOWFILE_AI_<PROVIDER>_RPM`` / ``_RPD``) and a time limit, with the place's ``surface`` and
the user passed on to the provider (so the counter and the prompt log name both), its tokens added to ``usage``, and
any failure raised as :class:`ModelUnavailable`. :func:`ask_json` adds the one tolerant parser and at most one repair
round; :func:`stream_model` is the call streamed.

:class:`AiNotSetUp` is the one answer when nothing can answer: a 409 whose detail is
``{"code": "AI_NOT_SET_UP", "message", "local_available"}``. Must not import ``litellm`` at module load.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Callable
from typing import Any

from fastapi import HTTPException
from sqlalchemy.orm import Session

from flowfile_core.ai import policy
from flowfile_core.ai.byok import (
    ProviderNotConfiguredError,
    detect_env_fallback,
    get_configured_provider,
    offered_by_server,
    own_credential,
    uses_own,
)
from flowfile_core.ai.json_payload import parse_json_payload
from flowfile_core.ai.providers import (
    LOCAL_PROVIDER_ID,
    PROVIDERS,
    LiteLLMProvider,
    LocalProvider,
    _litellm_base,
    is_resolvable_provider,
    resolvable_provider_names,
)
from flowfile_core.ai.providers.base import ChatResponse, Message, Provider, StreamChunk
from flowfile_core.ai.providers.local import LOCAL_NOT_RUNNING
from flowfile_core.ai.scheduler import default_scheduler
from flowfile_core.auth.sharing import sharing_enabled
from flowfile_core.database.models import User

logger = logging.getLogger(__name__)

NOT_SET_UP = "AI is not set up yet. Add a provider key, an Ollama address or the on-device model in Settings, AI."
TIME_LIMIT_SECONDS = 120.0
LOCAL_TIME_LIMIT_SECONDS = 300.0
USAGE_KEYS = ("calls", "prompt_tokens", "completion_tokens", "total_tokens", "cached_tokens")
_JSON_MODE = {"type": "json_object"}
_UNREADABLE = {
    "empty_response": "The model's answer was empty.",
    "parse_error": "The model's answer was not valid JSON.",
}


class AiNotSetUp(HTTPException):
    """No provider and no on-device model can answer; ``local_available`` says whether the on-device model can be."""

    def __init__(self, local_available: bool, message: str = NOT_SET_UP) -> None:
        self.local_available = local_available
        super().__init__(
            status_code=409,
            detail={"code": "AI_NOT_SET_UP", "message": message, "local_available": local_available},
        )


class ModelUnavailable(Exception):
    """The model gave no usable answer, in one sentence without provider internals.

    ``reason`` is the word the places answer with: ``timeout``, ``provider_error``, and from :func:`ask_json`
    ``empty_response``, ``parse_error`` or ``validation_error`` (JSON that is not an object).
    """

    def __init__(self, message: str, reason: str) -> None:
        super().__init__(message)
        self.reason = reason


def _local_status() -> tuple[bool, bool]:
    """``(installed, available)`` for the on-device model, read from disk only (no server is started)."""
    try:
        from flowfile_core.ai.local_model import manager

        return manager.is_installed(), manager.is_available()
    except Exception:  # noqa: BLE001
        logger.warning("local model status could not be read", exc_info=True)
        return False, False


def _local_running() -> bool:
    try:
        from flowfile_core.ai.local_model import manager

        return manager.is_running()
    except Exception:  # noqa: BLE001
        logger.warning("local model run state could not be read", exc_info=True)
        return False


def _may_start_local(db: Session, user_id: int) -> bool:
    """Anyone may start the on-device model off a shared server; on one only an administrator."""
    if not sharing_enabled():
        return True
    user = db.get(User, user_id)
    return bool(user is not None and user.is_admin)


def _local_offer(may_start: bool) -> bool:
    """Whether this person can use the on-device model: install or start it, or, when they may not, it runs."""
    installed, available = _local_status()
    if may_start:
        return installed or available
    return installed and _local_running()


def _on_device(model: str | None, may_start: bool) -> Provider:
    installed, available = _local_status()
    if not installed:
        raise AiNotSetUp(available and may_start)
    if not may_start and not _local_running():
        raise AiNotSetUp(False, LOCAL_NOT_RUNNING)
    return LocalProvider(model=model, may_start=may_start)


def _configured(db: Session, user_id: int, name: str) -> bool:
    """What the settings page calls configured, provided by the server or env fallback: a saved key of the person's
    own (any row for Ollama), the provider the server offers everyone, or the env var."""
    if uses_own(own_credential(db, user_id, name), name):
        return True
    return offered_by_server(db, name) or detect_env_fallback(name)


def _bare(name: str, model: str | None) -> str | None:
    """``model`` as a policy names it: without the provider's own prefix (``openai/gpt-x`` is ``gpt-x``)."""
    cls = LocalProvider if name == LOCAL_PROVIDER_ID else PROVIDERS.get(name)
    prefix = getattr(cls, "model_prefix", None)
    if model and prefix and model.startswith(prefix):
        return model[len(prefix) :]
    return model


def within_policy(
    db: Session, user_id: int, name: str, found: Provider, *, model: str | None, surface: str | None
) -> Provider:
    """``found`` as the server's policy lets it answer: with the model the request named when that is allowed (a 403
    with one sentence when it is not), else with a model the policy lists for the provider."""
    answering = _bare(name, getattr(found, "model", None))
    if model is not None:
        why = policy.refusal(name, _bare(name, model), db)
        if why is not None:
            raise HTTPException(status_code=403, detail=why)
        return found
    allowed = policy.model_for(name, answering, db)
    if allowed == answering or allowed is None:
        return found
    if name == LOCAL_PROVIDER_ID:
        return LocalProvider(model=allowed, may_start=_may_start_local(db, user_id))
    return get_configured_provider(db, user_id, name, surface=surface, model=allowed)


def resolve(db: Session, user_id: int, *, provider: str | None, model: str | None, surface: str) -> Provider:
    """The provider and model for one request.

    The named provider when one is named (an unknown name is a 404); else the first provider the person has
    configured; else the on-device model when it is installed; else :class:`AiNotSetUp`. Ollama counts as
    configured only with a saved row, named or not. The model is the one sent, else the surface's preset, else the
    provider's. On a shared server a person who is not an administrator gets the on-device model only while it
    runs, as a provider that never starts it; a person with no key of their own is answered through the provider the
    server offers everyone; and the server's policy (``ai/policy.py``) holds the answer: a provider or a named model
    it does not allow is a 403 with one sentence, a provider it does not allow is passed over when none was named,
    and a model nobody named is one it lists.
    """
    may_start = _may_start_local(db, user_id)
    if provider is not None:
        if not is_resolvable_provider(provider):
            raise HTTPException(
                status_code=404,
                detail=f"Unknown provider {provider!r}; supported: {resolvable_provider_names()}",
            )
        why = policy.refusal(provider, _bare(provider, model), db)
        if why is not None:
            raise HTTPException(status_code=403, detail=why)
        if provider == LOCAL_PROVIDER_ID:
            return within_policy(db, user_id, provider, _on_device(model, may_start), model=model, surface=surface)
        if provider == "ollama" and not _configured(db, user_id, provider):
            raise AiNotSetUp(_local_offer(may_start))
        try:
            found = get_configured_provider(db, user_id, provider, surface=surface, model=model)
        except ProviderNotConfiguredError as exc:
            raise AiNotSetUp(_local_offer(may_start), exc.message or NOT_SET_UP) from None
        return within_policy(db, user_id, provider, found, model=model, surface=surface)
    for name in PROVIDERS:
        if not policy.provider_allowed(name, db) or not _configured(db, user_id, name):
            continue
        if model is not None and policy.refusal(name, _bare(name, model), db) is not None:
            continue
        try:
            found = get_configured_provider(db, user_id, name, surface=surface, model=model)
        except ProviderNotConfiguredError:
            continue
        return within_policy(db, user_id, name, found, model=model, surface=surface)
    installed, available = _local_status()
    local_allowed = policy.provider_allowed(LOCAL_PROVIDER_ID, db)
    if local_allowed and installed and (may_start or _local_running()):
        found = LocalProvider(model=model, may_start=may_start)
        return within_policy(db, user_id, LOCAL_PROVIDER_ID, found, model=model, surface=surface)
    raise AiNotSetUp(available and may_start and local_allowed)


def _time_limit(provider: Any) -> float:
    return LOCAL_TIME_LIMIT_SECONDS if getattr(provider, "name", None) == LOCAL_PROVIDER_ID else TIME_LIMIT_SECONDS


async def _load_library(provider: Provider) -> None:
    """Import litellm off the event loop before a time limit starts, so the limit bounds the model's answer.

    The first import after a start takes seconds, which a short limit such as the intent router's must not count.
    A load that fails is logged and left to the provider's own call, which fails inside the limit.
    """
    if not isinstance(provider, LiteLLMProvider):
        return
    try:
        await asyncio.to_thread(_litellm_base._lazy_litellm)
    except Exception:  # noqa: BLE001
        logger.warning("the provider library did not load before the call", exc_info=True)


def _count(usage: dict[str, int], **added: int) -> None:
    for key in USAGE_KEYS:
        usage[key] = usage.get(key, 0) + added.get(key, 0)


async def ask_model(
    provider: Provider,
    messages: list[Message],
    *,
    surface: str,
    user_id: int | None,
    usage: dict[str, int] | None = None,
    max_tokens: int | None = None,
    response_format: dict[str, Any] | None = None,
    tools: list | None = None,
    timeout: float | None = None,
    session_id: str | None = None,
) -> ChatResponse:
    """The model's reply to ``messages``.

    The call is counted in ``usage`` before it goes, so a failed one counts; its tokens once it answers. ``timeout``
    covers the wait for the scheduler and the call, and starts once the provider's library is loaded.
    ``session_id`` goes on to the prompt log when given.
    """
    if usage is not None:
        _count(usage, calls=1)
    limit = timeout if timeout is not None else _time_limit(provider)
    session = {"session_id": session_id} if session_id is not None else {}
    await _load_library(provider)

    async def call() -> ChatResponse:
        async with default_scheduler().acquire(provider.name, surface=surface):
            return await provider.chat(
                messages,
                tools=tools,
                max_tokens=max_tokens,
                response_format=response_format,
                surface=surface,
                user_id=user_id,
                **session,
            )

    try:
        response = await asyncio.wait_for(call(), timeout=limit)
    except TimeoutError:
        raise ModelUnavailable("The model did not answer in time.", "timeout") from None
    except Exception as exc:  # noqa: BLE001
        logger.warning("%s: the provider raised %s", surface, type(exc).__name__)
        raise ModelUnavailable(f"The AI provider call failed ({type(exc).__name__}).", "provider_error") from exc
    if usage is not None:
        _count(usage, **{key: int(getattr(response.usage, key, 0) or 0) for key in USAGE_KEYS[1:]})
    return response


async def ask_json(
    provider: Provider,
    messages: list[Message],
    *,
    surface: str,
    user_id: int | None,
    usage: dict[str, int] | None = None,
    max_tokens: int | None = None,
    timeout: float | None = None,
    repair: Callable[[str], str | None] | None = None,
) -> dict:
    """The model's JSON object for ``messages``.

    ``repair`` reads the first answer and returns what to send back about it, or ``None`` when it will do; at most
    one round is sent back. ``timeout`` covers both calls and starts once the provider's library is loaded. Raises
    :class:`ModelUnavailable`, also when the answer taken is not a JSON object.
    """
    await _load_library(provider)
    deadline = None if timeout is None else time.monotonic() + timeout
    turns = list(messages)
    for attempt in (1, 2):
        remaining = None if deadline is None else deadline - time.monotonic()
        if remaining is not None and remaining <= 0:
            raise ModelUnavailable("The model did not answer in time.", "timeout")
        response = await ask_model(
            provider,
            turns,
            surface=surface,
            user_id=user_id,
            usage=usage,
            max_tokens=max_tokens,
            response_format=_JSON_MODE,
            timeout=remaining,
        )
        text = response.content or ""
        problem = repair(text) if repair is not None and attempt == 1 else None
        if problem is None:
            break
        turns = [*turns, Message(role="assistant", content=text), Message(role="user", content=problem)]
    payload, err = parse_json_payload(text, extract_object=True)
    if err is not None:
        raise ModelUnavailable(_UNREADABLE[err], err)
    if not isinstance(payload, dict):
        raise ModelUnavailable("The model's answer was not a JSON object.", "validation_error")
    return payload


async def stream_model(
    provider: Provider,
    messages: list[Message],
    *,
    surface: str,
    user_id: int | None,
    max_tokens: int | None = None,
) -> AsyncIterator[StreamChunk]:
    """The model's reply to ``messages``, chunk by chunk, under the scheduler and one time limit for the whole reply."""
    deadline = asyncio.get_running_loop().time() + _time_limit(provider)
    chunks = None
    try:
        async with asyncio.timeout_at(deadline):
            async with default_scheduler().acquire(provider.name, surface=surface):
                chunks = provider.stream(messages, max_tokens=max_tokens, surface=surface, user_id=user_id)
        while True:
            async with asyncio.timeout_at(deadline):
                try:
                    chunk = await anext(chunks)
                except StopAsyncIteration:
                    return
            yield chunk
    except TimeoutError:
        raise ModelUnavailable("The model did not answer in time.", "timeout") from None
    except Exception as exc:  # noqa: BLE001
        logger.warning("%s: the provider raised %s", surface, type(exc).__name__)
        raise ModelUnavailable(f"The AI provider call failed ({type(exc).__name__}).", "provider_error") from exc
    finally:
        if chunks is not None and hasattr(chunks, "aclose"):
            await chunks.aclose()


__all__ = [
    "NOT_SET_UP",
    "AiNotSetUp",
    "ModelUnavailable",
    "ask_json",
    "ask_model",
    "resolve",
    "stream_model",
    "within_policy",
]
