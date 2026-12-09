"""The assistant's model call and its clock, over the one call every AI place makes (``ai/call.py``).

:func:`call` asks through :func:`flowfile_core.ai.call.ask_model`: under the rate-limit scheduler and its time limit,
the call counted before it goes and its tokens once it answers, any failure raised as :class:`ModelUnavailable`.
:func:`wall_seconds` is how long a task may take with that provider; the clock runs at the task, not in the call.
"""

from __future__ import annotations

from typing import Any

from flowfile_core.ai import call as ai_call
from flowfile_core.ai.call import ModelUnavailable
from flowfile_core.ai.providers import LOCAL_PROVIDER_ID
from flowfile_core.ai.providers.base import Message
from flowfile_core.ai.record import Usage

WALL_SECONDS = ai_call.TIME_LIMIT_SECONDS
LOCAL_WALL_SECONDS = ai_call.LOCAL_TIME_LIMIT_SECONDS

__all__ = ["LOCAL_WALL_SECONDS", "WALL_SECONDS", "ModelUnavailable", "call", "new_usage", "wall_seconds"]


def new_usage() -> Usage:
    """A task's usage before its first call."""
    return Usage()


def wall_seconds(provider: Any) -> float:
    """How long a task may run with ``provider``: longer for the on-device model."""
    return LOCAL_WALL_SECONDS if getattr(provider, "name", None) == LOCAL_PROVIDER_ID else WALL_SECONDS


async def call(
    provider: Any,
    messages: list[Message],
    *,
    surface: str,
    max_tokens: int,
    user_id: int,
    usage: dict[str, int],
    response_format: dict[str, Any] | None = None,
) -> str:
    """The model's reply to ``messages``; the call is counted in ``usage`` before it goes, so a failed one counts."""
    response = await ai_call.ask_model(
        provider,
        messages,
        surface=surface,
        user_id=user_id,
        usage=usage,
        max_tokens=max_tokens,
        response_format=response_format,
    )
    return response.content or ""
