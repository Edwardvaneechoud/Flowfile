"""chat → agent auto-promotion classifier tests.

The classifier was simplified in round 2 to a single LLM call with
conversation history (no heuristic regexes). These tests cover the
remaining surface:

* ``test_classify_intent_calls_llm_with_user_message`` — the LLM sees the
  user's text and the system prompt; provider call uses
  ``response_format={"type": "json_object"}`` and ``tools=None``.
* ``test_classify_intent_history_is_forwarded_to_llm`` — recent chat
  turns are prepended between the system prompt and the user message
  (oldest first) so context-dependent messages like *"can you implement?"*
  classify against the prior assistant suggestion.
* ``test_classify_intent_history_is_bounded`` — the whole
  chat is passed, cut to a size; system messages are dropped.
* ``test_classify_intent_promotes_build_with_history`` — a stubbed LLM
  call with realistic history returns ``kind="build"`` and the verdict
  layer flips to ``"agent"``.
* ``test_classify_intent_falls_back_on_timeout`` — slow provider exceeds
  the timeout → ``kind="chat"`` confidence 0.
* ``test_classify_intent_falls_back_on_provider_error`` — provider raises
  → ``kind="chat"`` confidence 0.
* ``test_classify_intent_falls_back_on_malformed_json`` — provider
  returns non-JSON → ``kind="chat"`` confidence 0.
* ``test_classify_intent_strips_markdown_fences`` — provider wraps JSON
  in ```` ```json … ``` ```` → still parses.
* ``test_classify_intent_handles_empty_message`` — whitespace-only input
  short-circuits to chat without calling the LLM.
* ``test_classify_intent_no_provider_falls_back`` — ``provider=None`` →
  chat fallback (no exception).
* ``test_verdict_for_promotes_only_high_confidence_build`` — verdict
  layer applies the promotion threshold.
* ``test_lazy_litellm_contract_for_intent_router`` — importing the module
  doesn't pull ``litellm`` into ``sys.modules``.
"""

from __future__ import annotations

import asyncio
import importlib
import json
import re
import sys
import time
from typing import Any

import pytest

from flowfile_core.ai import intent_router
from flowfile_core.ai.intent_router import (
    HISTORY_CHARS,
    HISTORY_TURN_CHARS,
    PROMOTION_CONFIDENCE_THRESHOLD,
    IntentClassification,
    classify_intent,
    is_catalog_question,
    is_dashboard_question,
    is_node_request,
    is_data_question,
    verdict_for,
)
from flowfile_core.ai.providers.base import ChatResponse, Message, Usage


# Fakes


class _FakeProvider:
    """Provider stub for the LLM call. Records ``last_call_kwargs`` so tests
    can inspect ``messages`` (history forwarding) and ``response_format``."""

    name: str = "fake"
    model: str = "fake-haiku"
    supports_tools: bool = True
    supports_streaming: bool = True

    def __init__(
        self,
        *,
        content: str | None = None,
        sleep_before_response: float = 0.0,
        raise_exc: BaseException | None = None,
    ) -> None:
        self._content = content
        self._sleep = sleep_before_response
        self._raise = raise_exc
        self.last_call_kwargs: dict[str, Any] = {}

    async def chat(
        self,
        messages: list[Any],
        tools: list[Any] | None = None,
        max_tokens: int | None = None,
        response_format: dict[str, Any] | None = None,
        **_kw: Any,
    ) -> ChatResponse:
        self.last_call_kwargs = {
            "messages": messages,
            "tools": tools,
            "max_tokens": max_tokens,
            "response_format": response_format,
        }
        if self._sleep > 0:
            await asyncio.sleep(self._sleep)
        if self._raise is not None:
            raise self._raise
        return ChatResponse(
            model=self.model,
            content=self._content,
            tool_calls=[],
            finish_reason="stop",
            usage=Usage(),
        )

    def stream(self, *_a: Any, **_kw: Any):
        raise AssertionError("stream() should not be called by intent_router")


def _payload(kind: str, confidence: float, reason: str) -> str:
    return json.dumps({"kind": kind, "confidence": confidence, "reason": reason})


# LLM dispatch + history


@pytest.mark.asyncio
async def test_classify_intent_calls_llm_with_user_message() -> None:
    provider = _FakeProvider(content=_payload("chat", 0.9, "asks about lineage"))
    classification = await classify_intent(
        "what does this flow do",
        provider=provider,
    )
    assert classification.kind == "chat"
    assert classification.confidence == pytest.approx(0.9)

    messages = provider.last_call_kwargs["messages"]
    assert provider.last_call_kwargs["tools"] is None
    assert provider.last_call_kwargs["response_format"] == {"type": "json_object"}
    assert messages[0].role == "system"
    assert "intent classifier" in messages[0].content.lower()
    assert messages[-1].role == "user"
    assert messages[-1].content == "what does this flow do"


@pytest.mark.asyncio
async def test_classify_intent_history_is_forwarded_to_llm() -> None:
    """Recent chat turns are inserted between the system prompt and the user
    message (oldest first) so the LLM can use prior context."""
    provider = _FakeProvider(content=_payload("build", 0.85, "executes prior suggestion"))
    history = [
        Message(role="user", content="how do I get the number of customers per city?"),
        Message(role="assistant", content="Here's how you'd do it: group_by('city') ..."),
    ]
    await classify_intent(
        "can you implement?",
        history=history,
        provider=provider,
    )

    sent = provider.last_call_kwargs["messages"]
    assert sent[0].role == "system"
    assert sent[1].role == "user"
    assert "customers per city" in sent[1].content
    assert sent[2].role == "assistant"
    assert sent[2].content.startswith("Here's how")
    assert sent[3].role == "user"
    assert sent[3].content == "can you implement?"


@pytest.mark.asyncio
async def test_classify_intent_history_is_bounded() -> None:
    """The whole chat goes, however many turns it has, cut to a size: system messages are dropped, a long turn is
    clipped at ``HISTORY_TURN_CHARS`` and all of them stay within ``HISTORY_CHARS``."""
    history = [
        Message(role="system", content="stale system message"),
        *[Message(role=role, content=f"{role}-{i}") for i in range(8) for role in ("user", "assistant")],
        Message(role="user", content="msg-last"),
        Message(role="assistant", content="x" * (HISTORY_TURN_CHARS + 500)),
    ]
    provider = _FakeProvider(content=_payload("chat", 0.7, "..."))

    await classify_intent("follow-up", history=history, provider=provider)

    sent = provider.last_call_kwargs["messages"]
    assert [m.content for m in sent[1:-2]] == [m.content for m in history[1:-1]]
    assert len(sent[-2].content) == HISTORY_TURN_CHARS and sent[-2].content.endswith("...")
    assert sent[-1].content == "follow-up"

    await classify_intent("follow-up", history=[*history[-1:] * 9, *history[1:-1]], provider=provider)

    sent = provider.last_call_kwargs["messages"][1:-1]
    assert sum(len(m.content) for m in sent) <= HISTORY_CHARS
    assert [m.content for m in sent[-17:]] == [m.content for m in history[1:-1]]


@pytest.mark.asyncio
async def test_classify_intent_promotes_build_with_history() -> None:
    """End-to-end: a context-dependent message gets ``kind=build`` from the
    LLM and the verdict layer flips it to agent."""
    provider = _FakeProvider(content=_payload("build", 0.85, "follow-up to a suggestion"))
    classification = await classify_intent(
        "can you implement?",
        history=[
            Message(role="user", content="how do I count customers per city?"),
            Message(role="assistant", content="Add a group_by node grouping on city ..."),
        ],
        provider=provider,
    )
    assert classification.kind == "build"
    assert verdict_for(classification) == "agent"


# Direct-request patterns (no history) — pattern (1) of the build bullet


@pytest.mark.asyncio
async def test_classify_intent_promotes_polite_imperative_without_history() -> None:
    """A polite-form imperative ('can you …') that names its own action verb
    + target is a direct request — build regardless of prior context. The
    'can you' wrapper is courtesy, not a real question."""
    provider = _FakeProvider(content=_payload("build", 0.9, "direct request: 'can you add' with target 'sort node'"))
    classification = await classify_intent(
        "can you add a sort node on the customer column?",
        provider=provider,
    )
    assert classification.kind == "build"
    assert verdict_for(classification) == "agent"


@pytest.mark.asyncio
async def test_classify_intent_promotes_directive_phrasing_without_history() -> None:
    """'I want you to <action verb> <target>' is a directive — build with no
    prior assistant context required."""
    provider = _FakeProvider(content=_payload("build", 0.9, "directive 'I want you to' with action 'remove' on target 'filter'"))
    classification = await classify_intent(
        "I want you to remove the filter",
        provider=provider,
    )
    assert classification.kind == "build"
    assert verdict_for(classification) == "agent"


@pytest.mark.asyncio
async def test_classify_intent_promotes_bare_imperative_with_target_without_history() -> None:
    """Bare imperative + action target ('implement a left join …') is a
    direct request — build with no prior context."""
    provider = _FakeProvider(content=_payload("build", 0.9, "bare imperative with action verb + target"))
    classification = await classify_intent(
        "implement a left join between users and orders",
        provider=provider,
    )
    assert classification.kind == "build"
    assert verdict_for(classification) == "agent"


def test_system_prompt_covers_direct_request_patterns() -> None:
    """Regression guard: the classifier prompt must keep the worked
    examples that distinguish direct requests (pattern 1 — promote
    regardless of history) from bare confirmations (pattern 2 — need
    prior build-shaped context). The user-visible behavior change in
    the auto-mode classifier rests on these examples."""
    prompt = intent_router._LLM_SYSTEM_PROMPT
    assert "DIRECT REQUEST" in prompt
    assert "BARE CONFIRMATION" in prompt
    assert "courtesy, not a real question" in prompt
    assert "can you add a sort node" in prompt
    assert "I want you to add a filter" in prompt
    assert "implement a left join" in prompt
    assert "ONLY for the bare-confirmation case" in prompt


def test_the_prompt_sends_flow_statements_to_build_value_questions_to_data_and_code_requests_to_chat() -> None:
    prompt = intent_router._LLM_SYSTEM_PROMPT
    assert "FLOW CHANGE RULE" in prompt
    assert "'it should be EUR not USD'" in prompt
    assert "A short correction right after the assistant described the open flow" in prompt
    assert "FLOW VALUES RULE. This rule wins over the line in the DATA RULE" in prompt
    assert "also when it says 'the input'" in prompt
    assert "TEXT RULE" in prompt
    assert "also when it says 'here' or 'add'" in prompt
    # the earlier rules stay as they were; the new ones come after them
    assert prompt.index("SCHEMA PAGE RULE") < prompt.index("FLOW CHANGE RULE")
    assert "Reply with the full reply shape, with profile. No prose outside the JSON." in prompt


def test_the_catalog_rule_sends_a_question_for_the_data_a_table_goes_with_to_the_catalog_and_keeps_its_lines() -> None:
    prompt = intent_router._LLM_SYSTEM_PROMPT
    rule = prompt[prompt.index("CATALOG RULE") : prompt.index("DASHBOARD RULE")]
    assert "a question for the other tables or data that a table of the open flow, a selected step" in rule
    assert 'user: "what else could this be combined with?"' in rule
    # the lines it wins over and stays beside are still there
    assert "  - a question about the open flow, its steps or the tables it reads is 'chat'.\n" in rule
    assert "is not 'catalog' on any page, also when it asks how they relate, join or differ" in rule


# Failure modes


@pytest.mark.asyncio
async def test_classify_intent_falls_back_on_timeout() -> None:
    provider = _FakeProvider(
        content=_payload("build", 0.9, "ignored"),
        sleep_before_response=1.0,
    )
    classification = await classify_intent(
        "anything",
        provider=provider,
        timeout=0.05,
    )
    assert classification.kind == "chat"
    assert classification.confidence == 0.0
    assert "timed out" in classification.reason


@pytest.mark.asyncio
async def test_the_time_limit_starts_once_the_provider_library_is_loaded(monkeypatch: pytest.MonkeyPatch) -> None:
    """On a fresh core the first load of the provider library outlasts the router's limit; the answer still counts."""
    import time
    from types import SimpleNamespace

    from flowfile_core.ai.providers import _litellm_base
    from flowfile_core.ai.providers.openai import OpenAIProvider

    reply = _payload("data", 0.9, "a number worked out from a table")
    loads: list[int] = []

    async def acompletion(**_kwargs: Any) -> Any:
        await asyncio.sleep(0.01)
        message = SimpleNamespace(content=reply, tool_calls=None)
        return SimpleNamespace(choices=[SimpleNamespace(message=message, finish_reason="stop")], usage=None)

    def first_load_is_slow() -> Any:
        if not loads:
            time.sleep(0.8)
        loads.append(1)
        return SimpleNamespace(acompletion=acompletion)

    monkeypatch.setattr(_litellm_base, "_lazy_litellm", first_load_is_slow)
    classification = await classify_intent(
        "how much did we sell last year",
        provider=OpenAIProvider(model="gpt-test", api_key="sk-test"),
        timeout=0.3,
    )

    assert (classification.kind, verdict_for(classification)) == ("data", "ask")


@pytest.mark.asyncio
async def test_the_router_waits_longer_until_the_provider_has_answered_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """The first calls after a start may take seconds more than the default; a call that timed out does not count."""
    monkeypatch.setattr(intent_router, "_answered", set())
    provider = _FakeProvider(content=_payload("chat", 0.9, "a question"))
    slow = _FakeProvider(content=_payload("chat", 0.9, "a question"), sleep_before_response=1.0)
    on_device = _FakeProvider(content=_payload("chat", 0.9, "a question"))
    on_device.name = "local"

    cold = intent_router.time_limit(provider)
    await classify_intent("what is a join?", provider=slow, timeout=0.05)
    after_a_timeout = intent_router.time_limit(provider)
    await classify_intent("what is a join?", provider=provider)

    assert (cold, after_a_timeout) == (intent_router.COLD_START_TIMEOUT_SECONDS, 20.0)
    assert intent_router.time_limit(provider) == intent_router.DEFAULT_TIMEOUT_SECONDS == 10.0
    assert intent_router.time_limit(on_device) == intent_router.ON_DEVICE_TIMEOUT_SECONDS == 30.0


@pytest.mark.asyncio
async def test_classify_intent_falls_back_on_provider_error() -> None:
    provider = _FakeProvider(raise_exc=RuntimeError("boom"))
    classification = await classify_intent(
        "anything",
        provider=provider,
    )
    assert classification.kind == "chat"
    assert classification.confidence == 0.0
    assert "failed" in classification.reason.lower()


@pytest.mark.asyncio
async def test_classify_intent_falls_back_on_malformed_json() -> None:
    provider = _FakeProvider(content="not json at all")
    classification = await classify_intent(
        "anything",
        provider=provider,
    )
    assert classification.kind == "chat"
    assert classification.confidence == 0.0
    assert "malformed" in classification.reason.lower()


@pytest.mark.asyncio
async def test_classify_intent_strips_markdown_fences() -> None:
    fenced = "```json\n" + _payload("chat", 0.7, "asks about lineage") + "\n```"
    provider = _FakeProvider(content=fenced)
    classification = await classify_intent(
        "what does this flow do",
        provider=provider,
    )
    assert classification.kind == "chat"
    assert classification.confidence == pytest.approx(0.7)


@pytest.mark.asyncio
async def test_classify_intent_handles_empty_message() -> None:
    """Whitespace-only input short-circuits to chat without calling the LLM."""
    provider = _FakeProvider(content=_payload("build", 0.99, "ignored"))
    classification = await classify_intent(
        "   \n\t",
        provider=provider,
    )
    assert classification.kind == "chat"
    assert classification.confidence == 1.0
    assert provider.last_call_kwargs == {}, "provider.chat must not be called for empty input"


@pytest.mark.asyncio
async def test_classify_intent_no_provider_falls_back() -> None:
    classification = await classify_intent("anything", provider=None)
    assert classification.kind == "chat"
    assert classification.confidence == 0.0
    assert "no provider" in classification.reason.lower()


# Verdict mapping


def test_verdict_for_promotes_only_high_confidence_build() -> None:
    above = IntentClassification(
        kind="build",
        confidence=PROMOTION_CONFIDENCE_THRESHOLD + 0.1,
        reason="…",
    )
    at = IntentClassification(
        kind="build",
        confidence=PROMOTION_CONFIDENCE_THRESHOLD,
        reason="…",
    )
    below = IntentClassification(
        kind="build",
        confidence=PROMOTION_CONFIDENCE_THRESHOLD - 0.1,
        reason="…",
    )
    chat = IntentClassification(kind="chat", confidence=0.99, reason="…")
    ambiguous = IntentClassification(kind="ambiguous", confidence=0.95, reason="…")

    assert verdict_for(above) == "agent"
    assert verdict_for(at) == "agent"
    assert verdict_for(below) == "chat"
    assert verdict_for(chat) == "chat"
    assert verdict_for(ambiguous) == "chat"


def test_a_sure_build_with_no_flow_open_is_agent_where_asks_can_be_made() -> None:
    build = IntentClassification(kind="build", confidence=0.85, reason="asks to build what the chat described")
    unsure = IntentClassification(kind="build", confidence=PROMOTION_CONFIDENCE_THRESHOLD - 0.1, reason="…")

    assert verdict_for(build, has_flow=False) == "agent"
    assert verdict_for(build, has_flow=False, may_ask=False) == "chat"
    assert verdict_for(build, has_flow=True) == "agent"
    assert verdict_for(build) == "agent"
    assert verdict_for(unsure, has_flow=False) == "chat"


@pytest.mark.asyncio
async def test_a_build_keeps_the_models_follow_only_with_no_flow_open_and_a_bare_confirmation_always_follows() -> None:
    async def _read(follow: bool, has_flow: bool | None) -> IntentClassification:
        reply = json.dumps({"kind": "build", "confidence": 0.9, "follow": follow, "reason": "-"})
        return await classify_intent("Implement it in a flow", provider=_FakeProvider(content=reply), has_flow=has_flow)

    offered = [
        Message(role="user", content="How do I join sales to the regions?"),
        Message(role="assistant", content='Join them on region_id. Say "do it" and I\'ll build this as a new flow.'),
    ]
    confirmed = await classify_intent("do it", history=offered, provider=None, has_flow=False)

    assert [(await _read(True, False)).follow, (await _read(False, False)).follow] == [True, False]
    assert [(await _read(True, True)).follow, (await _read(True, None)).follow] == [False, False]
    assert (confirmed.kind, confirmed.follow, verdict_for(confirmed, has_flow=False)) == ("build", True, "agent")


def test_dashboard_prompt_drafting_and_data_cleaning_are_in_the_classifier_prompt() -> None:
    from flowfile_core.ai.intent_router import _LLM_SYSTEM_PROMPT

    dashboard_rule = _LLM_SYSTEM_PROMPT[
        _LLM_SYSTEM_PROMPT.index("DASHBOARD RULE") : _LLM_SYSTEM_PROMPT.index("SELECTED STEP RULE")
    ]
    assert "prompt for a dashboard" in dashboard_rule
    assert "can you write a prompt first for a good dashboard" in dashboard_rule
    conversation_rule = _LLM_SYSTEM_PROMPT[_LLM_SYSTEM_PROMPT.index("CONVERSATION RULE") :]
    assert "clean, fix, convert, prepare or transform" in conversation_rule
    assert "I think we first have to clean the data. Can you do this?" in conversation_rule
    assert "can you fix these issues (date is not a date)?" in conversation_rule


def test_the_node_rule_tells_a_custom_node_from_a_step_of_a_flow() -> None:
    from flowfile_core.ai.intent_router import _LLM_SYSTEM_PROMPT

    node_rule = _LLM_SYSTEM_PROMPT[
        _LLM_SYSTEM_PROMPT.index("NODE RULE") : _LLM_SYSTEM_PROMPT.index("CONVERSATION RULE")
    ]
    assert "create a custom node that removes the spaces around text" in node_rule
    assert "add a node that sorts by date" in node_rule
    assert "I would like a step that gets the length of a string column" in node_rule
    assert "I asked whether to build this as a custom node." in node_rule
    assert "actually, make it a custom node that turns text into upper case" in node_rule
    assert "\"follow\" is true with 'node' only for that bare confirmation" in node_rule
    assert '| "node"' in _LLM_SYSTEM_PROMPT


@pytest.mark.asyncio
async def test_a_node_reading_is_a_chat_and_counts_only_when_very_sure() -> None:
    from flowfile_core.ai.intent_router import NODE_CONFIDENCE_THRESHOLD

    async def _read(confidence: float) -> IntentClassification:
        reply = json.dumps({"kind": "node", "confidence": confidence, "follow": True, "profile": True, "reason": "-"})
        return await classify_intent("create a custom node", provider=_FakeProvider(content=reply), has_flow=True)

    sure, almost = await _read(NODE_CONFIDENCE_THRESHOLD), await _read(NODE_CONFIDENCE_THRESHOLD - 0.05)
    built = IntentClassification(kind="build", confidence=0.95, reason="-")

    # follow stays with node: it tells a bare yes to the app's question from a request of its own
    assert (sure.kind, sure.follow, sure.profile) == ("node", True, False)
    assert [verdict_for(c, has_flow=flow) for c in (sure, almost) for flow in (True, False)] == ["chat"] * 4
    assert [is_node_request(c) for c in (sure, almost, built)] == [True, False, False]
    assert NODE_CONFIDENCE_THRESHOLD > PROMOTION_CONFIDENCE_THRESHOLD
    assert (is_dashboard_question(sure), is_catalog_question(sure), is_data_question(sure)) == (False, False, False)


@pytest.mark.asyncio
async def test_a_data_reply_is_an_ask_and_follow_is_read_only_with_it() -> None:
    reply = json.dumps({"kind": "data", "confidence": 0.85, "follow": True, "reason": "splits the last answer"})
    provider = _FakeProvider(content=reply)
    classification = await classify_intent(
        "and by region?", provider=provider, has_flow=False, sources_in_context=1
    )
    chat = await classify_intent(
        "what is a join?",
        provider=_FakeProvider(content=json.dumps({"kind": "chat", "confidence": 0.9, "follow": True, "reason": "-"})),
    )

    assert (classification.kind, classification.follow, verdict_for(classification)) == ("data", True, "ask")
    assert verdict_for(classification, may_ask=False) == "chat"
    assert provider.last_call_kwargs["messages"][0].content.endswith(
        "Context: no flow is open; tables in the chat's context: 1."
    )
    assert (chat.kind, chat.follow) == ("chat", False)


def test_a_data_question_is_one_also_where_no_ask_can_be_made() -> None:
    sure = IntentClassification(kind="data", confidence=PROMOTION_CONFIDENCE_THRESHOLD, reason="-")
    unsure = IntentClassification(kind="data", confidence=PROMOTION_CONFIDENCE_THRESHOLD - 0.1, reason="-")
    built = IntentClassification(kind="build", confidence=0.9, reason="-")

    assert (is_data_question(sure), verdict_for(sure, may_ask=False)) == (True, "chat")
    assert is_data_question(unsure) is False
    assert is_data_question(built) is False


@pytest.mark.asyncio
async def test_the_catalog_and_dashboard_kinds_are_read_as_chats_and_an_unknown_kind_still_falls_back() -> None:
    async def _read(kind: str, confidence: float) -> IntentClassification:
        reply = json.dumps({"kind": kind, "confidence": confidence, "follow": True, "profile": True, "reason": "-"})
        return await classify_intent("what data do we have?", provider=_FakeProvider(content=reply), has_flow=True)

    catalog, dashboard = await _read("catalog", 0.85), await _read("dashboard", 0.85)
    unsure, unknown = await _read("catalog", PROMOTION_CONFIDENCE_THRESHOLD - 0.1), await _read("report", 0.9)

    assert [(c.kind, c.follow, c.profile, verdict_for(c, has_flow=True)) for c in (catalog, dashboard)] == [
        ("catalog", False, False, "chat"),
        ("dashboard", False, False, "chat"),
    ]
    assert (is_catalog_question(catalog), is_dashboard_question(catalog)) == (True, False)
    assert (is_catalog_question(dashboard), is_dashboard_question(dashboard)) == (False, True)
    assert (is_catalog_question(unsure), is_data_question(catalog)) == (False, False)
    assert (unknown.kind, unknown.confidence, verdict_for(unknown)) == ("chat", 0.0, "chat")


# Lazy-litellm contract


def test_lazy_litellm_contract_for_intent_router() -> None:
    """Importing ``flowfile_core.ai.intent_router`` must not import ``litellm``."""
    sys.modules.pop("litellm", None)
    importlib.reload(intent_router)
    assert "litellm" not in sys.modules


# Surface key — round 4


def test_intent_classifier_has_dedicated_surface_key() -> None:
    """The classifier owns its own surface key — not borrowed from's
    ``settings_autocomplete``. Audit-log filtering and per-surface model
    tuning treat the two as independent.
    """
    assert intent_router.SURFACE == "intent_classifier"


def test_intent_classifier_surface_in_lockstep_across_providers() -> None:
    """Every provider's ``surface_models`` carries an ``intent_classifier``
    entry pointing at a Haiku-class (or equivalent fast/cheap) model. Drift
    guard so adding a future provider without this entry fails the test
    suite at PR time."""
    from flowfile_core.ai.context import builder as ctx_builder
    from flowfile_core.ai.context import budget as ctx_budget
    from flowfile_core.ai.providers import (
        AnthropicProvider,
        GoogleProvider,
        GroqProvider,
        OllamaProvider,
        OpenAIProvider,
        OpenRouterProvider,
    )
    from flowfile_core.ai.tools import registry as tool_registry

    assert "intent_classifier" in ctx_builder.SURFACE_TO_LEVEL
    assert "intent_classifier" in tool_registry.get_args(tool_registry.SurfaceLiteral)

    # SURFACE_PRESETS — empty frozenset because the classifier never
    # invokes tools (single-shot strict-JSON judgement).
    assert tool_registry.SURFACE_PRESETS["intent_classifier"] == frozenset()

    tool_registry._check_preset_coverage()

    for provider_cls in (
        AnthropicProvider,
        OpenAIProvider,
        GoogleProvider,
        GroqProvider,
        OpenRouterProvider,
        OllamaProvider,
    ):
        assert "intent_classifier" in provider_cls.surface_models, (
            f"{provider_cls.__name__} missing intent_classifier in surface_models"
        )

    # Budget table has an entry — strictly smaller than ``cmd_k`` because
    # the classifier prompt is tighter (system + ≤4 turns + current message).
    classifier_budget = ctx_budget.surface_budget("intent_classifier")
    cmd_k_budget = ctx_budget.surface_budget("cmd_k")
    assert classifier_budget[0] <= cmd_k_budget[0]
    assert classifier_budget[1] <= cmd_k_budget[1]


def test_conversation_rule_covers_follow_ups_pointing_at_a_named_table() -> None:
    prompt = intent_router._LLM_SYSTEM_PROMPT
    assert "named or described particular tables" in prompt
    assert 'user: "How many rows does this table have?"' in prompt
    assert 'user: "Can you add it to a flow?"' in prompt


@pytest.mark.asyncio
async def test_the_router_reads_more_of_a_long_chat_on_a_cloud_model_and_is_told_what_is_left_out() -> None:
    ideas = "Ideas:\n1. Total per city\n2. Top cities\n3. Late orders"
    history = [Message(role="assistant", content=ideas), *[Message(role="user", content="w" * 390)] * 25]
    sent = {}
    for name in ("fake", "local"):
        provider = _FakeProvider(content=_payload("build", 0.9, "..."))
        provider.name = name
        await classify_intent("build the third idea", history=history, provider=provider)
        sent[name] = provider.last_call_kwargs["messages"]

    assert sent["fake"][1].content == ideas and "left out.)" not in sent["fake"][0].content[-60:]
    assert sum(len(m.content) for m in sent["local"][1:-1]) <= intent_router.LOCAL_HISTORY_CHARS
    assert sent["local"][0].content.endswith("earlier messages are left out.)")


def test_an_undo_is_acted_on_only_when_sure_and_with_a_flow_open() -> None:
    def said(confidence: float, has_flow: bool | None) -> bool:
        read = IntentClassification(kind="undo", confidence=confidence, reason="-")
        assert verdict_for(read, has_flow=has_flow) == "chat"
        return intent_router.is_undo_request(read, has_flow=has_flow)

    assert said(0.9, True)
    assert not said(0.4, True) and not said(0.9, False) and not said(0.9, None)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("message", "names"),
    [
        ("read /data/my files/products.csv and count the products", True),
        ("lees C:\\files\\sales.xlsx in", True),
        ("read '~/orders.parquet' and count", True),
        ("read products.csv", False),
        ("compare 2023 / 2024 totals in orders.csv", False),
        ("what is revenue / orders in orders.csv?", False),
        ("what is 3/4 of the orders?", False),
    ],
)
async def test_a_message_that_names_a_file_by_its_path_is_pointed_at_its_rule(message: str, names: bool) -> None:
    provider = _FakeProvider(content=_payload("build", 0.9, "..."))

    await classify_intent(message, provider=provider, has_flow=True, sources_in_context=2, files_in_context=2)

    last = provider.last_call_kwargs["messages"][0].content.rsplit("\n\n", 1)[1]
    assert ("The message names a file by its path" in last) is names


# the patterns as they were when each could take the square of the text's length
_OLD_NAMES_PATH = re.compile(
    r"(?:^|[\s\"'`(])(?:/(?=[^\s\"'`])|~[/\\]|[A-Za-z]:[/\\]|\\\\)[^\n]*?"
    r"\.(?:csv|tsv|txt|xlsx?|parquet|json|ndjson|ipc|arrow|avro)\b",
    re.IGNORECASE,
)
_OLD_DRAG = re.compile(r"\bdrag\s+\*?\*?\w[\w ]*\*?\*?\s+from\b", re.IGNORECASE)
_DRAG = next(p for p in intent_router._BUILD_SHAPE_PATTERNS if p.pattern.startswith(r"\bdrag"))


@pytest.mark.parametrize(
    ("message", "names"),
    [
        ("/data/orders.csv", True),
        ("read /data/my files/products.csv and count the products", True),
        ("read (/data/orders.csv)", True),
        ('read "/data/my files/orders.JSON"', True),
        ("read `/data/orders.ndjson`", True),
        ("lees C:\\files\\sales.xlsx in", True),
        ("open d:/files/my sales.xls", True),
        ("open \\\\server\\share\\sales.parquet", True),
        ("read '~/orders.parquet' and count", True),
        ("read ~\\orders.tsv", True),
        ("read this:\n/data/orders.avro\nand count", True),
        ("read this:\r\n\t/data/orders.arrow\r\nand count", True),
        ("look in /data and read orders.csv", True),
        ("not / this, but /data/orders.csv", True),
        ("orders.csv is in /data, next to items.csv", True),
        ("read products.csv", False),
        ("read ./data/orders.csv", False),
        ("read ../orders.csv", False),
        ("read data/orders.csv", False),
        ("read data\\orders.csv", False),
        ("read https://example.com/orders.csv", False),
        ("orders.csv is in /data", False),
        ("look in /data\nand read orders.csv", False),
        ("read /data/orders.csvx", False),
        ("read /data/orders.docx", False),
        ("read /data/orders", False),
        ("/\norders.csv", False),
        ("compare 2023 / 2024 totals in orders.csv", False),
        ("what is revenue / orders in orders.csv?", False),
        ("what is 3/4 of the orders?", False),
        ("", False),
    ],
)
def test_a_path_is_recognised_as_the_old_pattern_did(message: str, names: bool) -> None:
    assert intent_router._names_path(message) is names
    assert (_OLD_NAMES_PATH.search(message) is not None) is names


@pytest.mark.parametrize(
    ("reply", "offers"),
    [
        ("Drag a Sort node from the sidebar.", True),
        ("drag **Group by** from the list", True),
        ("drag *Sort* from the list", True),
        ("drag **Group by **  from the list", True),
        ("drag x from the list", True),
        ("drag a Sort node\nfrom the sidebar", True),
        ("drag a Sort node, then drag a Filter from the sidebar", True),
        ("drag a new group by node and a sort node and a filter node and an output node onto the canvas "
         "from the panel on the left", True),
        ("drag from the sidebar", False),
        ("drag a node, from the sidebar", False),
        ("drag ***Sort*** from the list", False),
        ("drag a node fromage", False),
        ("dragging a node from the list", False),
    ],
)
def test_a_reply_that_says_to_drag_a_node_is_recognised_as_the_old_pattern_did(reply: str, offers: bool) -> None:
    assert (_DRAG.search(reply) is not None) is offers
    assert (_OLD_DRAG.search(reply) is not None) is offers


@pytest.mark.parametrize("part", ["\t\\\\", " /a", '"/a', " c:/", " ~/", " /a.csvx", "/ ", ".csv"])
def test_a_long_hostile_message_is_read_for_a_path_quickly(part: str) -> None:
    message = "\t/ " + part * 100_000
    started = time.perf_counter()
    intent_router._names_path(message)
    assert time.perf_counter() - started < 2


@pytest.mark.parametrize(
    "reply",
    ["drag " * 20_000, "drag a" + " " * 100_000, "drag a " * 10_000 + " " * 50_000],
    ids=["words", "spaces", "words-then-spaces"],
)
def test_a_long_hostile_reply_is_read_for_an_offer_quickly(reply: str) -> None:
    started = time.perf_counter()
    assert not any(p.search(reply) for p in intent_router._BUILD_SHAPE_PATTERNS)
    assert time.perf_counter() - started < 5
