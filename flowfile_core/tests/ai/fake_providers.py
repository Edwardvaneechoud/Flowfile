"""Fake model providers the AI tests share.

``ScriptedProvider`` and ``RecordingProvider`` stand in for the provider itself. ``fake_litellm`` sits lower, at
litellm's ``acompletion``, so the real provider resolution and ``LiteLLMProvider`` still run: use it where that path is
part of what a test checks.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Callable, Sequence
from types import SimpleNamespace
from typing import Any

import pytest

from flowfile_core.ai.providers import _litellm_base
from flowfile_core.ai.providers.base import ChatResponse, StreamChunk, ToolCall, Usage

Reply = str | tuple[str | None, list[ToolCall]] | None


def _sent(calls: list[list[Any]]) -> str:
    """Every message of every call but the fixed system prompts (their examples hold made-up values)."""
    return "\n".join(str(m.content) for call in calls for m in call if m.role != "system")


class ScriptedProvider:
    """A chat provider answering each call with the next scripted reply; it keeps the messages, tools and surface
    of each call. A reply is its text or ``(text, tool calls)``; once the script runs out every call gets ``then``, by default
    an empty answer."""

    name = "openai"
    model = "scripted"
    supports_tools = True
    supports_streaming = True

    def __init__(self, replies: Sequence[Reply] = (), then: Reply = None) -> None:
        self.replies = list(replies)
        self.then = then
        self.calls: list[list[Any]] = []
        self.tools: list[list[Any]] = []
        self.surfaces: list[str | None] = []

    async def chat(self, messages, tools=None, **kwargs) -> ChatResponse:  # type: ignore[no-untyped-def]
        self.calls.append(list(messages))
        self.tools.append(list(tools or []))
        self.surfaces.append(kwargs.get("surface"))
        reply = self.replies.pop(0) if self.replies else self.then
        content, tool_calls = (reply, []) if reply is None or isinstance(reply, str) else reply
        finish = "tool_calls" if tool_calls else "stop"
        return ChatResponse(
            model=self.model, content=content, tool_calls=tool_calls, finish_reason=finish, usage=Usage()
        )


    def stream(self, messages, **kwargs):  # type: ignore[no-untyped-def]
        """A streamed call: it keeps the messages like :meth:`chat` and streams the next reply as one chunk."""
        self.calls.append(list(messages))
        self.surfaces.append(kwargs.get("surface"))
        reply = self.replies.pop(0) if self.replies else self.then
        text = reply if isinstance(reply, str) else (reply[0] if reply else None)

        async def _chunks() -> AsyncIterator[StreamChunk]:
            yield StreamChunk(content_delta=text or "ok")
            yield StreamChunk(finish_reason="stop")

        return _chunks()

    @property
    def prompt(self) -> str:
        """Every message of the last call."""
        return "\n".join(m.content or "" for m in self.calls[-1]) if self.calls else ""

    @property
    def sent(self) -> str:
        """Every message of every call but the system prompts."""
        return _sent(self.calls)


class RecordingProvider:
    """A provider that answers each call with ``answer(messages)`` and keeps every prompt it was sent."""

    name = "fake"
    model = "fake-model"

    def __init__(self, answer: Callable[[list[Any]], Any]) -> None:
        self.answer = answer
        self.calls: list[list[Any]] = []

    async def chat(self, messages, tools=None, max_tokens=None, response_format=None, **kwargs):  # type: ignore[no-untyped-def]
        self.calls.append(list(messages))
        reply = self.answer(list(messages))
        return ChatResponse(model=self.model, content=reply if isinstance(reply, str) else json.dumps(reply))

    @property
    def sent(self) -> str:
        """Every message of every call but the system prompts."""
        return _sent(self.calls)


class LitellmRecorder:
    """``litellm.acompletion`` answering each call with the next scripted reply and keeping every prompt. Once the
    replies run out every call gets ``then``; with no ``then`` such a call raises."""

    def __init__(self, replies: Sequence[str], then: str | None = None) -> None:
        self.replies = list(replies)
        self.then = then
        self.calls: list[list[dict]] = []

    async def __call__(self, **kwargs):  # type: ignore[no-untyped-def]
        self.calls.append(kwargs["messages"])
        content = self.then if not self.replies and self.then is not None else self.replies.pop(0)
        message = SimpleNamespace(content=content, tool_calls=None)
        return SimpleNamespace(choices=[SimpleNamespace(message=message, finish_reason="stop")], usage=None)

    @property
    def sent(self) -> str:
        """Every message of every call, the system prompts included."""
        return "\n".join(str(m.get("content")) for call in self.calls for m in call)

    def first_prompt(self) -> str:
        return next(m["content"] for m in self.calls[0] if m["role"] == "user")


def fake_litellm(
    monkeypatch: pytest.MonkeyPatch, replies: Sequence[str] = (), then: str | None = None
) -> LitellmRecorder:
    """Answer litellm's calls with a ``LitellmRecorder`` for the test."""
    recorder = LitellmRecorder(replies, then)
    monkeypatch.setattr(_litellm_base, "_lazy_litellm", lambda: SimpleNamespace(acompletion=recorder))
    return recorder
