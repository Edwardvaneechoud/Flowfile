"""``Provider`` Protocol and supporting MCP-shaped message / tool types.

Every per-vendor adapter conforms to this Protocol so retry /
scheduler, audit / metrics, and SSE encoding can wrap a single seam
without provider-specific branches.

The dotted ``ToolSpec.name`` (e.g. ``flowfile.graph.add_filter``) is
the MCP naming convention. ``ToolSpec.parameters`` is
JSON-Schema-2020-12 and is passed through to litellm's standard
``tools[].function`` shape.
"""

from collections.abc import AsyncIterator
from typing import Any, Literal, Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field

Role = Literal["system", "user", "assistant", "tool"]


class ToolCall(BaseModel):
    """A model-emitted tool call.

    ``id`` is the provider-issued correlation token used to thread the tool
    result back via a follow-up message with ``role="tool"``.
    """

    id: str
    name: str
    arguments: dict[str, Any] = Field(default_factory=dict)


class Message(BaseModel):
    """A single chat message in the canonical (provider-agnostic) shape."""

    role: Role
    content: str | None = None
    tool_calls: list[ToolCall] | None = None
    tool_call_id: str | None = None
    name: str | None = None


class ToolSpec(BaseModel):
    """An MCP-shaped tool the model may call.

    Four audiences for the prose / shape fields:

    * ``description`` — short, JSON-Schema-shaped summary forwarded to
      the provider's tools API (kept terse — every byte counts on the
      per-call wire).
    * ``long_description`` — agent-shaped narrative ("when to call
      this tool"). Appended to tool-calling surfaces so the model
      disambiguates between tools.
    * ``user_instructions`` — user-shaped narrative ("how does the
      user do this in the UI"). Appended to read-only / advisory
      surfaces (chat / explain / lineage / docgen) so the model cites
      real palette labels and settings field names instead of
      hallucinating UI elements. Empty for non-node-type tools (graph
      ops / schema ops / codegen / meta — the user can't reach these
      directly through the canvas anyway).
    * ``agent_payload_example`` — a fully-validatable JSON payload, only
      set for node types whose Pydantic shape diverges from what an LLM
      would naively guess (group_by, pivot, join, fuzzy_match, select,
      unpivot, text_to_rows). Surfaced ONLY on tool-calling surfaces
      (agent / agent_complex). The CI test parses each example and runs
      it through ``NodeXxx.model_validate`` so a Pydantic-shape change
      breaks the test before any user hits the agent retry loop.
    """

    name: str
    description: str
    long_description: str = ""
    user_instructions: str = ""
    agent_payload_example: str = ""
    parameters: dict[str, Any] = Field(default_factory=dict)


class Usage(BaseModel):
    """A call's tokens. ``cached_tokens`` is the part of ``prompt_tokens`` the provider read from its prompt cache, 0
    where it does not say."""

    prompt_tokens: int = 0
    completion_tokens: int = 0
    total_tokens: int = 0
    cached_tokens: int = 0


class ChatResponse(BaseModel):
    """Result of a single non-streaming chat call."""

    model: str
    content: str | None = None
    tool_calls: list[ToolCall] = Field(default_factory=list)
    finish_reason: str | None = None
    usage: Usage = Field(default_factory=Usage)


class StreamChunk(BaseModel):
    """A delta from a streaming response.

    Tool-call deltas arrive incrementally from most providers; we surface a
    ``tool_call_delta`` only once the call is structurally complete (id +
    name + parsable arguments) so downstream consumers don't have to
    re-implement the buffering. ``content_delta`` is plain-text streaming.
    ``usage`` comes alone on a chunk after the finish chunk when the provider reports it.
    """

    model_config = ConfigDict(extra="forbid")

    content_delta: str | None = None
    tool_call_delta: ToolCall | None = None
    finish_reason: str | None = None
    usage: Usage | None = None


@runtime_checkable
class Provider(Protocol):
    """Common interface for LLM backends.

    Implementations live in ``providers/{name}.py`` and share the
    litellm backing via ``providers/_litellm_base.py``. The seam is
    intentionally thin so the rate-limit scheduler and audit log can
    wrap the Provider without provider-specific awareness.
    """

    name: str
    model: str
    supports_tools: bool
    supports_streaming: bool
    # TODO: Unresolved attribute reference 'default_model' for class
    # 'Provider'. LiteLLMProvider subclasses expose
    # `default_model: ClassVar[str]` but the Protocol doesn't declare
    # it, so static analysers warn at call sites like `p.default_model`.
    # Resolution: either add `default_model: str` to the Protocol
    # surface, or migrate call sites to `.model` (the resolved model
    # after surface routing).

    async def chat(
        self,
        messages: list[Message],
        tools: list[ToolSpec] | None = None,
        max_tokens: int | None = None,
        response_format: dict[str, Any] | None = None,
    ) -> ChatResponse: ...

    def stream(
        self,
        messages: list[Message],
        tools: list[ToolSpec] | None = None,
        max_tokens: int | None = None,
    ) -> AsyncIterator[StreamChunk]: ...
