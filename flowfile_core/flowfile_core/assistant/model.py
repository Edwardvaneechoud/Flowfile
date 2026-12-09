"""The assistant's one model call and its one clock.

:func:`call` asks the provider under the rate-limit scheduler (``FLOWFILE_AI_<PROVIDER>_RPM`` / ``_RPD``), counts the
call before it goes and its tokens once it answers, and turns any provider error into :class:`ModelUnavailable`.
:func:`wall_seconds` is how long a task may take with that provider; the clock runs at the task, not in the call.
"""

from __future__ import annotations

import logging
from typing import Any

from flowfile_core.ai.providers import LOCAL_PROVIDER_ID
from flowfile_core.ai.providers.base import Message
from flowfile_core.ai.scheduler import default_scheduler

logger = logging.getLogger(__name__)

WALL_SECONDS = 120.0
LOCAL_WALL_SECONDS = 300.0
TOKENS = ("prompt_tokens", "completion_tokens", "total_tokens")


class ModelUnavailable(Exception):
    """The provider raised; ``detail`` says so as the task keeps it."""

    def __init__(self, error: BaseException) -> None:
        self.detail = f"The provider raised {type(error).__name__}."
        super().__init__(self.detail)


def new_usage() -> dict[str, int]:
    """A task's usage before its first call."""
    return {"calls": 0, **dict.fromkeys(TOKENS, 0)}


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
    usage["calls"] += 1
    extra = {"response_format": response_format} if response_format is not None else {}
    try:
        async with default_scheduler().acquire(provider.name, surface=surface):
            response = await provider.chat(messages, max_tokens=max_tokens, surface=surface, user_id=user_id, **extra)
    except Exception as exc:  # noqa: BLE001
        logger.warning("assistant %s: the provider raised %s", surface, type(exc).__name__)
        raise ModelUnavailable(exc) from exc
    for key in TOKENS:
        usage[key] += int(getattr(response.usage, key, 0) or 0)
    return response.content or ""
