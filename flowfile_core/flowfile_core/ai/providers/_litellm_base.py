"""Shared litellm-backed ``LiteLLMProvider`` concrete class.

``litellm`` is the default backing library so all six vendors
(Anthropic / OpenAI / Google / Groq / OpenRouter / Ollama) share one
async dispatch path. Per-vendor subclasses only carry config —
``name``, ``default_model``, capability flags, optional ``api_base``
for self-hosted, and the surface→model map.

The litellm import is **lazy** (inside ``chat`` / ``stream``) so
importing ``flowfile_core.ai.providers`` stays cheap. Tests
monkeypatch ``litellm.acompletion``.
"""

from __future__ import annotations

import json
import logging
import re
import time
from collections.abc import AsyncIterator
from typing import Any, ClassVar, TypedDict

from flowfile_core.ai.providers.base import (
    ChatResponse,
    Message,
    StreamChunk,
    ToolCall,
    ToolSpec,
    Usage,
)

logger = logging.getLogger(__name__)

_WIRE_NAME_UNSAFE = re.compile(r"[^a-zA-Z0-9_-]")
_WIRE_NAME_MAX = 64


def wire_tool_name(name: str) -> str:
    """Spell a tool name the way every vendor accepts it.

    Flowfile's tools are dotted (``flowfile.graph.connect``); OpenAI-style
    APIs refuse anything outside ``^[a-zA-Z0-9_-]+$`` (64 chars at most), so a
    dot becomes ``__`` on the wire and the response is mapped back with
    :func:`_tool_name_map`.
    """
    return _WIRE_NAME_UNSAFE.sub("_", name.replace(".", "__"))[:_WIRE_NAME_MAX]


def _tool_name_map(tools: list[ToolSpec] | None, messages: list[Message]) -> dict[str, str]:
    """Wire name → Flowfile name for every tool name one request carries.

    The encoding is not injective (``a.b`` and ``a__b``, or two names that
    differ only past 64 characters), so a collision keeps the first name and
    logs a warning; the registry test keeps the shipped tools collision-free.
    """
    names = [t.name for t in tools or []]
    for msg in messages:
        names.extend(tc.name for tc in msg.tool_calls or [])
        if msg.role == "tool" and msg.name:
            names.append(msg.name)
    mapping: dict[str, str] = {}
    for name in names:
        wire = wire_tool_name(name)
        known = mapping.setdefault(wire, name)
        if known != name:
            logger.warning("tool names %r and %r share wire name %r; replies decode to the first", known, name, wire)
    return mapping


def _lazy_litellm() -> Any:
    """Lazy-import ``litellm`` and silence its verbose info banner.

    litellm prints ``Provider List: https://docs.litellm.ai/docs/providers``
    (and similar info banners) to stdout on every error and on some
    success paths, polluting server logs. Setting
    ``litellm.suppress_debug_info = True`` after import is the supported
    way to silence them. The attribute write is idempotent — applying it
    on every call is a single dict-store, far cheaper than guarding with
    a flag, and keeps the lazy-import contract intact (the module stays
    out of the import graph until first ``chat`` / ``stream`` call).
    """
    import litellm

    litellm.suppress_debug_info = True
    return litellm


class LiteLLMKwargs(TypedDict, total=False):
    """The litellm.acompletion kwargs `_build_kwargs` produces.

    `total=False` so all keys are individually optional — `model` and
    `messages` are always set in practice; the rest are conditional on
    constructor / call args.
    """

    model: str
    messages: list[dict[str, Any]]
    tools: list[dict[str, Any]]
    max_tokens: int
    max_completion_tokens: int
    reasoning_effort: str
    custom_llm_provider: str
    allowed_openai_params: list[str]
    api_key: str
    api_base: str
    stream: bool
    stream_options: dict[str, Any]
    response_format: dict[str, Any]


class LiteLLMProvider:
    """Concrete provider using litellm for the actual LLM dispatch.

    Subclasses set ``name``, ``default_model``, ``model_prefix``
    (litellm's vendor route, e.g. ``"anthropic/"``), capability
    flags, and the ``surface_models`` map. They typically don't
    override ``chat()`` / ``stream()`` — the Pydantic ↔ litellm
    shape translation is identical across vendors thanks to litellm's
    standardisation.
    """

    name: ClassVar[str] = "_litellm_base"
    default_model: ClassVar[str] = ""
    model_prefix: ClassVar[str] = ""
    supports_tools: ClassVar[bool] = True
    supports_streaming: ClassVar[bool] = True
    surface_models: ClassVar[dict[str, str]] = {}
    default_api_base: ClassVar[str | None] = None
    # Vendor-wide request kwargs merged into every litellm call (e.g. Ollama's
    # thinking switch). Empty by default, so other providers' kwargs are
    # exactly the explicit ones; an explicit per-call kwarg is never
    # overridden.
    extra_params: ClassVar[dict[str, Any]] = {}

    def __init__(
        self,
        model: str | None = None,
        *,
        api_key: str | None = None,
        api_base: str | None = None,
    ) -> None:
        self.model = self._normalise_model(model or self.default_model)
        self.api_key = api_key
        self.api_base = api_base or self.default_api_base

    @classmethod
    def _normalise_model(cls, model: str) -> str:
        """Apply the litellm vendor prefix if it isn't already present."""
        if not cls.model_prefix:
            return model
        if model.startswith(cls.model_prefix):
            return model
        return f"{cls.model_prefix}{model}"

    @classmethod
    def resolve_model_for_surface(cls, surface: str | None) -> str:
        if surface and surface in cls.surface_models:
            return cls.surface_models[surface]
        return cls.default_model

    def _stream_tells_usage(self) -> bool:
        """Whether to ask a stream for its token counts. A person's own address may refuse the unknown field."""
        return self.api_base == self.default_api_base

    def _build_kwargs(
        self,
        messages: list[Message],
        tools: list[ToolSpec] | None,
        max_tokens: int | None,
        *,
        stream: bool,
        response_format: dict[str, Any] | None = None,
    ) -> LiteLLMKwargs:
        kwargs: LiteLLMKwargs = {
            "model": self.model,
            "messages": [_message_to_litellm(m) for m in messages],
        }
        if tools:
            kwargs["tools"] = [_tool_to_litellm(t) for t in tools]
        if max_tokens is not None:
            kwargs["max_tokens"] = max_tokens
        if self.api_key:
            kwargs["api_key"] = self.api_key
        if self.api_base:
            kwargs["api_base"] = self.api_base
        if stream:
            kwargs["stream"] = True
            if self._stream_tells_usage():
                kwargs["stream_options"] = {"include_usage": True}
        if response_format is not None:
            kwargs["response_format"] = response_format
        for key, value in self.extra_params.items():
            kwargs.setdefault(key, value)  # type: ignore[misc]
        return kwargs

    async def chat(
        self,
        messages: list[Message],
        tools: list[ToolSpec] | None = None,
        max_tokens: int | None = None,
        response_format: dict[str, Any] | None = None,
        *,
        surface: str | None = None,
        session_id: str | None = None,
        user_id: int | None = None,
    ) -> ChatResponse:
        from flowfile_core.ai.providers.endpoints import check_before_call

        await check_before_call(self.api_base)
        litellm = _lazy_litellm()

        kwargs = self._build_kwargs(
            messages,
            tools,
            max_tokens,
            stream=False,
            response_format=response_format,
        )
        started_at = time.perf_counter()
        error: str | None = None
        result: ChatResponse | None = None
        try:
            response = await litellm.acompletion(**kwargs)
            result = _response_from_litellm(response, model=self.model, names=_tool_name_map(tools, messages))
            return result
        except Exception as exc:
            error = repr(exc)
            raise
        finally:
            latency_ms = int((time.perf_counter() - started_at) * 1000)
            _record_call_telemetry(
                provider=self.name,
                surface=surface,
                model=self.model,
                error=error,
            )
            _record_chat_log(
                provider=self.name,
                model=self.model,
                surface=surface,
                session_id=session_id,
                user_id=user_id,
                messages=messages,
                tools=tools,
                max_tokens=max_tokens,
                response=result,
                latency_ms=latency_ms,
                error=error,
            )

    async def stream(
        self,
        messages: list[Message],
        tools: list[ToolSpec] | None = None,
        max_tokens: int | None = None,
        *,
        surface: str | None = None,
        session_id: str | None = None,
        user_id: int | None = None,
    ) -> AsyncIterator[StreamChunk]:
        from flowfile_core.ai.providers.endpoints import check_before_call

        await check_before_call(self.api_base)
        litellm = _lazy_litellm()

        kwargs = self._build_kwargs(messages, tools, max_tokens, stream=True)
        started_at = time.perf_counter()
        error: str | None = None
        aggregated_text: list[str] = []
        aggregated_tool_calls: list[ToolCall] = []
        finish_reason: str | None = None
        try:
            response = await litellm.acompletion(**kwargs)
            tool_buffer: dict[int, _PartialToolCall] = {}
            names = _tool_name_map(tools, messages)
            async for raw_chunk in response:
                for chunk in _chunks_from_litellm(raw_chunk, tool_buffer, names):
                    if chunk.content_delta:
                        aggregated_text.append(chunk.content_delta)
                    if chunk.tool_call_delta is not None:
                        aggregated_tool_calls.append(chunk.tool_call_delta)
                    if chunk.finish_reason:
                        finish_reason = chunk.finish_reason
                    yield chunk
        except Exception as exc:
            error = repr(exc)
            raise
        finally:
            latency_ms = int((time.perf_counter() - started_at) * 1000)
            _record_call_telemetry(
                provider=self.name,
                surface=surface,
                model=self.model,
                error=error,
            )
            _record_stream_log(
                provider=self.name,
                model=self.model,
                surface=surface,
                session_id=session_id,
                user_id=user_id,
                messages=messages,
                tools=tools,
                max_tokens=max_tokens,
                response_text="".join(aggregated_text) if aggregated_text else None,
                response_tool_calls=aggregated_tool_calls,
                finish_reason=finish_reason,
                latency_ms=latency_ms,
                error=error,
            )


def _message_to_litellm(msg: Message) -> dict[str, Any]:
    """Translate a Pydantic ``Message`` to litellm's dict shape."""
    out: dict[str, Any] = {"role": msg.role}
    if msg.content is not None:
        out["content"] = msg.content
    if msg.tool_calls:
        out["tool_calls"] = [
            {
                "id": tc.id,
                "type": "function",
                "function": {
                    "name": wire_tool_name(tc.name),
                    "arguments": json.dumps(tc.arguments),
                },
            }
            for tc in msg.tool_calls
        ]
    if msg.tool_call_id:
        out["tool_call_id"] = msg.tool_call_id
    if msg.name:
        out["name"] = wire_tool_name(msg.name) if msg.role == "tool" else msg.name
    return out


def _tool_to_litellm(tool: ToolSpec) -> dict[str, Any]:
    """Translate an MCP-shaped ``ToolSpec`` to litellm's tools[] entry."""
    return {
        "type": "function",
        "function": {
            "name": wire_tool_name(tool.name),
            "description": tool.description,
            "parameters": tool.parameters,
        },
    }


def _response_from_litellm(response: Any, *, model: str, names: dict[str, str] | None = None) -> ChatResponse:
    """Translate a litellm completion response to a ``ChatResponse``.

    ``names`` maps wire tool names back to Flowfile's; a name it lacks is kept.
    """
    names = names or {}
    choice = response.choices[0]
    message = choice.message
    content = getattr(message, "content", None)
    finish_reason = getattr(choice, "finish_reason", None)
    tool_calls: list[ToolCall] = []
    raw_calls = getattr(message, "tool_calls", None) or []
    for raw in raw_calls:
        function = getattr(raw, "function", None)
        if function is None:
            continue
        name = getattr(function, "name", None)
        if not name:
            continue
        args_raw = getattr(function, "arguments", "") or ""
        arguments = _parse_arguments(args_raw)
        tool_calls.append(
            ToolCall(
                id=getattr(raw, "id", "") or "",
                name=names.get(name, name),
                arguments=arguments,
            )
        )

    return ChatResponse(
        model=model,
        content=content,
        tool_calls=tool_calls,
        finish_reason=finish_reason,
        usage=_usage(getattr(response, "usage", None)) or Usage(),
    )


class _PartialToolCall:
    """Mutable buffer for an in-flight streamed tool call.

    Providers stream tool calls as a series of (index, name?, arguments-fragment)
    deltas. We accumulate fragments until ``finish_reason`` flips to
    ``"tool_calls"`` (or the call is otherwise structurally complete) and then
    surface a single ``StreamChunk.tool_call_delta``.
    """

    __slots__ = ("id", "name", "arguments")

    def __init__(self) -> None:
        self.id: str = ""
        self.name: str = ""
        self.arguments: str = ""

    def update(self, delta: Any) -> None:
        if getattr(delta, "id", None):
            self.id = delta.id
        function = getattr(delta, "function", None)
        if function is None:
            return
        if getattr(function, "name", None):
            self.name = function.name
        fragment = getattr(function, "arguments", None)
        if fragment:
            self.arguments += fragment

    def is_complete(self) -> bool:
        if not (self.id and self.name):
            return False
        if not self.arguments:
            return True
        try:
            json.loads(self.arguments)
        except json.JSONDecodeError:
            return False
        return True

    def to_tool_call(self, names: dict[str, str]) -> ToolCall:
        return ToolCall(id=self.id, name=names.get(self.name, self.name), arguments=_parse_arguments(self.arguments))


def _chunks_from_litellm(
    raw_chunk: Any,
    tool_buffer: dict[int, _PartialToolCall],
    names: dict[str, str] | None = None,
) -> list[StreamChunk]:
    """Translate a single litellm streaming chunk into ``StreamChunk`` deltas.

    May produce 0, 1, or 2 chunks (a content delta + a finish marker, etc.). The tokens come on a chunk of their own
    after the finish chunk, since the call asks for them (``stream_options``).
    """
    out: list[StreamChunk] = []
    usage = _usage(getattr(raw_chunk, "usage", None))
    if usage is not None and usage.total_tokens:
        out.append(StreamChunk(usage=usage))
    if not getattr(raw_chunk, "choices", None):
        return out

    choice = raw_chunk.choices[0]
    delta = getattr(choice, "delta", None)
    finish_reason = getattr(choice, "finish_reason", None)

    if delta is not None:
        content = getattr(delta, "content", None)
        if content:
            out.append(StreamChunk(content_delta=content))

        for tc_delta in getattr(delta, "tool_calls", None) or []:
            index = getattr(tc_delta, "index", 0) or 0
            partial = tool_buffer.setdefault(index, _PartialToolCall())
            partial.update(tc_delta)

    if finish_reason:
        for partial in tool_buffer.values():
            if partial.is_complete():
                out.append(StreamChunk(tool_call_delta=partial.to_tool_call(names or {})))
        tool_buffer.clear()
        out.append(StreamChunk(finish_reason=finish_reason))

    return out


def _usage(found: Any) -> Usage | None:
    """The tokens a provider reported, or ``None`` when it reported none."""
    if found is None:
        return None

    def count(source: Any, key: str) -> int:
        value = source.get(key) if isinstance(source, dict) else getattr(source, key, None)
        return int(value) if isinstance(value, int | float) else 0

    details = found.get("prompt_tokens_details") if isinstance(found, dict) else None
    if details is None:
        details = getattr(found, "prompt_tokens_details", None)
    return Usage(
        prompt_tokens=count(found, "prompt_tokens"),
        completion_tokens=count(found, "completion_tokens"),
        total_tokens=count(found, "total_tokens"),
        cached_tokens=count(details, "cached_tokens"),
    )


def _parse_arguments(raw: str | dict[str, Any]) -> dict[str, Any]:
    if isinstance(raw, dict):
        return raw
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        logger.warning("Provider emitted non-JSON tool arguments: %r", raw[:200])
        return {}
    if not isinstance(parsed, dict):
        return {}
    return parsed


# Telemetry + prompt-log hooks
#
# Imports below are kept inside the helper functions for the same reason as
# ``litellm`` — keeping ``providers/_litellm_base`` cheap to import. The
# wrappers also swallow logging errors so a misconfigured log dir / disk
# pressure / serialisation hiccup never crashes the actual LLM call.


def _record_call_telemetry(
    *,
    provider: str,
    surface: str | None,
    model: str,
    error: str | None,
) -> None:
    """Bump the ``flowfile_ai_provider_call_total`` counter.

    Independent of ``FLOWFILE_AI_LOG_PROMPTS`` — the counter is cheap and
    always-on so dashboards see traffic regardless of whether prompt
    transcripts are being captured. Failures are swallowed.
    """
    try:
        from flowfile_core.ai.metrics import record_provider_call

        record_provider_call(
            provider=provider,
            surface=surface,
            model=model,
            status="error" if error else "success",
        )
    except Exception:  # noqa: BLE001 — telemetry must not crash the call path
        logger.warning("provider call telemetry failed", exc_info=True)


def _record_chat_log(
    *,
    provider: str,
    model: str,
    surface: str | None,
    session_id: str | None,
    user_id: int | None,
    messages: list[Message],
    tools: list[ToolSpec] | None,
    max_tokens: int | None,
    response: ChatResponse | None,
    latency_ms: int,
    error: str | None,
) -> None:
    """Append one prompt-log entry for a non-streaming chat call."""
    try:
        from flowfile_core.ai.prompt_log import (
            build_entry_from_chat,
            is_logging_enabled,
            log_prompt,
        )

        if not is_logging_enabled():
            return
        entry = build_entry_from_chat(
            provider=provider,
            model=model,
            messages=messages,
            tools=tools,
            max_tokens=max_tokens,
            response=response,
            latency_ms=latency_ms,
            error=error,
            surface=surface,
            session_id=session_id,
            user_id=user_id,
        )
        log_prompt(entry)
    except Exception:  # noqa: BLE001 — prompt-log must not crash the call path
        logger.warning("prompt_log: chat-side write failed", exc_info=True)


def _record_stream_log(
    *,
    provider: str,
    model: str,
    surface: str | None,
    session_id: str | None,
    user_id: int | None,
    messages: list[Message],
    tools: list[ToolSpec] | None,
    max_tokens: int | None,
    response_text: str | None,
    response_tool_calls: list[ToolCall],
    finish_reason: str | None,
    latency_ms: int,
    error: str | None,
) -> None:
    """Append one prompt-log entry for a streaming call.

    Aggregates the per-chunk deltas the streaming wrapper accumulates;
    one line per LLM call, not per chunk.
    """
    try:
        from flowfile_core.ai.prompt_log import (
            build_entry_from_stream,
            is_logging_enabled,
            log_prompt,
        )

        if not is_logging_enabled():
            return
        entry = build_entry_from_stream(
            provider=provider,
            model=model,
            messages=messages,
            tools=tools,
            max_tokens=max_tokens,
            response_text=response_text,
            response_tool_calls=response_tool_calls,
            finish_reason=finish_reason,
            latency_ms=latency_ms,
            error=error,
            surface=surface,
            session_id=session_id,
            user_id=user_id,
        )
        log_prompt(entry)
    except Exception:  # noqa: BLE001 — prompt-log must not crash the call path
        logger.warning("prompt_log: stream-side write failed", exc_info=True)
