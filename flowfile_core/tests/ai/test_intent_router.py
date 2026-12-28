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

from flowfile_core.ai import intent_router, memory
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
    assert [m.content for m in sent[1:-3]] == [m.content for m in history[1:-1]]
    assert len(sent[-3].content) == HISTORY_TURN_CHARS and sent[-3].content.endswith("...")
    # the reply was cut, so the app says so in its note
    assert sent[-2].content.startswith("[App note]\n(Some earlier messages are cut short.")
    assert sent[-1].content == "follow-up"

    await classify_intent("follow-up", history=[*history[-1:] * 9, *history[1:-1]], provider=provider)

    sent = provider.last_call_kwargs["messages"][1:-2]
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
    prompt = intent_router.system_prompt()
    assert "DIRECT REQUEST" in prompt
    assert "BARE CONFIRMATION" in prompt
    assert "courtesy, not a real question" in prompt
    assert "can you add a sort node" in prompt
    assert "I want you to add a filter" in prompt
    assert "implement a left join" in prompt
    assert "ONLY for the bare-confirmation case" in prompt


def test_the_prompt_sends_flow_statements_to_build_value_questions_to_data_and_code_requests_to_chat() -> None:
    prompt = intent_router.system_prompt()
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
    prompt = intent_router.system_prompt()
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
    prompt = intent_router.system_prompt()

    dashboard_rule = prompt[prompt.index("DASHBOARD RULE") : prompt.index("NODE RULE.")]
    assert "prompt for a dashboard" in dashboard_rule
    assert "can you write a prompt first for a good dashboard" in dashboard_rule
    conversation_rule = prompt[prompt.index("CONVERSATION RULE") :]
    assert "clean, fix, convert, prepare or transform" in conversation_rule
    assert "I think we first have to clean the data. Can you do this?" in conversation_rule
    assert "can you fix these issues (date is not a date)?" in conversation_rule


def test_the_node_rule_tells_a_custom_node_from_a_step_of_a_flow() -> None:
    prompt = intent_router.system_prompt()

    node_rule = prompt[prompt.index("NODE RULE") : prompt.index("CONVERSATION RULE")]
    assert "create a custom node that removes the spaces around text" in node_rule
    assert "add a node that sorts by date" in node_rule
    assert "I would like a step that gets the length of a string column" in node_rule
    assert "I asked whether to build this as a custom node." in node_rule
    assert "actually, make it a custom node that turns text into upper case" in node_rule
    assert "\"follow\" is true with 'node' only for that bare confirmation" in node_rule
    assert '| "node"' in prompt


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
    assert provider.last_call_kwargs["messages"][-2].content == (
        "[App note]\nContext: no flow is open; tables in the chat's context: 1."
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
    prompt = intent_router.system_prompt()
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

    assert sent["fake"][1].content == ideas and len(sent["fake"]) == 28
    assert sum(len(m.content) for m in sent["local"][1:-2]) <= intent_router.LOCAL_HISTORY_CHARS
    assert sent["local"][-2].content.startswith("[App note]\n(")
    assert "earlier messages are left out. A message that points at something not shown" in sent["local"][-2].content
    assert sent["local"][-2].content.endswith("an order to build it is still 'build'.)")
    # one system message, the first: the on-device model's template takes no other
    assert [m.role for m in sent["local"]].count("system") == 1
    assert sent["local"][0].content == sent["fake"][0].content


def _most_tokens(messages: list[Message]) -> float:
    """The most tokens the on-device request can take: our instructions and note at the rate they count at, the chat
    and the message as they count (:func:`test_typed_text_counts_at_no_less_than_the_model_reads`), and what the
    template writes around each earlier turn."""
    typed = sum(intent_router._typed_tokens(m.content) for m in [*messages[1:-2], messages[-1]])
    ours = len(messages[0].content) + len(messages[-2].content)
    return ours / intent_router.LOCAL_FIXED_CHARS_PER_TOKEN + typed + 5 * len(messages[1:-2])


_PROSE = "Can you add up the revenue per region, and then show the ten customers with the highest value? "


@pytest.mark.parametrize(
    ("text", "tokens"),
    [
        (_PROSE * 10, 201),
        ("Kun je de omzet per regio optellen en de lege regels verwijderen? " * 10, 152),
        ("Bitte die Lieferverzögerungen getrennt auflisten, mit den Rückerstattungen. " * 10, 201),
        ("17,482.10,NORTH,2024-03-11\n" * 50, 1150),
        ("3f2b8c1e-9a4d-4e77-b1c0-5d2e8f6a7b90\n" * 20, 720),
        ("[amount] * 1.21\nif [region] == 'EU' then 1 else 0 endif\n" * 20, 520),
        ("w" * 380, 190),
        ("12 " * 200, 600),
    ],
)
def test_typed_text_counts_at_no_less_than_the_model_reads(text: str, tokens: int) -> None:
    """``tokens`` is what Qwen3.5's vocabulary makes of the text; words may count at most twice that."""
    counted = intent_router._typed_tokens(text)
    assert tokens <= counted
    assert len(text) / tokens < 3 or counted <= 2 * tokens


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("has_flow", "page", "length"), [(True, "designer", 3_000), (False, None, 5_000), (False, None, 8_000)]
)
async def test_a_long_message_in_words_and_the_chat_before_it_go_whole_on_the_on_device_model(
    monkeypatch: pytest.MonkeyPatch, has_flow: bool, page: str | None, length: int
) -> None:
    from flowfile_core.ai.local_model import manager

    monkeypatch.setattr(manager, "get_ctx_size", lambda: 16_384)
    provider = _FakeProvider(content=_payload("build", 0.9, "..."))
    provider.name = "local"
    history = [Message(role="user", content=(_PROSE * 4)[:380]) for _ in range(20)]
    message = (_PROSE * 90)[:length]

    await classify_intent(message, history=history, provider=provider, has_flow=has_flow, page_name=page)

    messages = provider.last_call_kwargs["messages"]
    assert messages[-1].content == message.strip()
    assert sum(len(m.content) for m in messages[1:-2]) > 3_000
    assert _most_tokens(messages) <= 16_384 - intent_router.DEFAULT_MAX_TOKENS


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("window", "message", "fits"),
    [(32_768, "yes", True), (16_384, "yes", True), (16_384, "x " * 5_000, False), (8_192, "yes", False)],
)
async def test_the_on_device_chat_is_sized_from_the_models_window(
    monkeypatch: pytest.MonkeyPatch, window: int, message: str, fits: bool
) -> None:
    from flowfile_core.ai.local_model import manager

    monkeypatch.setattr(manager, "get_ctx_size", lambda: window)
    history = [Message(role="user", content=f"{i} " + "w" * 380) for i in range(25)]
    provider = _FakeProvider(content=_payload("build", 0.9, "..."))
    provider.name = "local"
    sent: list[Any] = []

    await classify_intent(message, history=history, provider=provider, has_flow=True, page_name="designer", sent=sent)

    messages = provider.last_call_kwargs["messages"]
    size = _most_tokens(messages)
    chat = sum(len(turn.content) for turn in sent)
    room = window - intent_router.DEFAULT_MAX_TOKENS
    assert [m.content for m in messages[1:-2]] == [turn.content for turn in sent]
    # what is said last always goes, at an old reply's length; anything more only where the window has it
    assert 0 < chat <= intent_router.LOCAL_HISTORY_CHARS and sent[-1].content.startswith("24 ")
    assert size <= room or (window == 8_192 and chat <= memory.OLD_REPLY_CHARS)
    assert (chat > 3_000) is fits


@pytest.mark.asyncio
@pytest.mark.parametrize("turns", [0, 25])
@pytest.mark.parametrize("page", ["designer", "catalog"])
async def test_a_message_the_on_device_window_cannot_hold_goes_without_its_middle(
    monkeypatch: pytest.MonkeyPatch, page: str, turns: int
) -> None:
    from flowfile_core.ai.local_model import manager

    window = 16_384 if turns else 14_500
    monkeypatch.setattr(manager, "get_ctx_size", lambda: window)
    history = [Message(role="user", content=f"{i} " + "w" * 380) for i in range(turns)]
    message = "Clean this list: " + "1,7," * 1_990 + "and add it as a step."

    async def sent(name: str, text: str) -> list[Message]:
        provider = _FakeProvider(content=_payload("build", 0.9, "..."))
        provider.name = name
        await classify_intent(text, history=history, provider=provider, has_flow=True, page_name=page)
        return provider.last_call_kwargs["messages"]

    messages = await sent("local", message)
    said = messages[-1].content
    assert _most_tokens(messages) <= window - intent_router.DEFAULT_MAX_TOKENS
    assert intent_router.LOCAL_MESSAGE_CHARS <= len(said) < len(message)
    assert said.startswith("Clean this list: ") and said.endswith("and add it as a step.")
    assert "\n(The middle of this message is left out.)\n" in said
    assert (await sent("local", message[:900]))[-1].content == message[:900]
    assert (await sent("openai", message))[-1].content == message


_THREE_IDEAS = "Here are three ideas for this flow:\n\n" + "\n".join(
    f"{i}. **{name}**: {'; '.join(['group the rows, sum what each one adds up to and keep the ten highest'] * 2)}"
    for i, name in enumerate(("Total per city", "Top customers", "Late orders"), start=1)
)


@pytest.mark.asyncio
async def test_the_on_device_router_sees_the_whole_list_the_message_picks_from(monkeypatch: pytest.MonkeyPatch) -> None:
    """A flow open, a catalog step selected and a file attached, at the default window: the page's rules, the rules on
    a selection and the one on steps all go, and counted at 3 characters a token they left the chat 240."""
    from flowfile_core.ai.local_model import manager

    monkeypatch.setattr(manager, "get_ctx_size", lambda: 16_384)
    provider = _FakeProvider(content=_payload("build", 0.9, "..."))
    provider.name = "local"
    history = [Message(role="user", content="what can I do with this?"), Message(role="assistant", content=_THREE_IDEAS)]

    await classify_intent(
        "build the third one", history=history, provider=provider, has_flow=True, page_name="designer",
        page_kinds=["table"], selected_nodes=1, sources_in_context=1, files_in_context=1, steps_addable=False,
    )  # fmt: skip

    messages = provider.last_call_kwargs["messages"]
    assert [m.content for m in messages[1:-2]] == [turn.content for turn in history]
    assert "3. **Late orders**" in messages[2].content
    note = messages[-2].content
    assert "SELECTED STEP RULE." in note and "STEPS RULE." in note and "attached files" in note
    assert _most_tokens(messages) <= 16_384 - intent_router.DEFAULT_MAX_TOKENS


@pytest.mark.asyncio
async def test_a_chat_of_very_many_one_word_turns_stays_in_the_on_device_window(monkeypatch: pytest.MonkeyPatch) -> None:
    from flowfile_core.ai.local_model import manager

    monkeypatch.setattr(manager, "get_ctx_size", lambda: 16_384)
    provider = _FakeProvider(content=_payload("build", 0.9, "..."))
    provider.name = "local"
    history = [Message(role=role, content="12") for role in ("user", "assistant")] * 250

    await classify_intent(
        "build the third one", history=history, provider=provider, has_flow=True, page_name="designer",
        page_kinds=["table"], selected_nodes=1, sources_in_context=1, files_in_context=1, steps_addable=False,
    )  # fmt: skip

    messages = provider.last_call_kwargs["messages"]
    assert _most_tokens(messages) <= 16_384 - intent_router.DEFAULT_MAX_TOKENS
    assert "earlier messages are left out" in messages[-2].content


_ALWAYS = (
    "DIRECT REQUEST", "BARE CONFIRMATION", "DATA RULE.", "APP NOTE.", "PAGE LINE.", "PROFILE RULE.", "BARE ORDER RULE.",
    "TEXT RULE.", "CATALOG RULE.", "DASHBOARD RULE.", "NODE RULE.",
    "A question how undo works is 'chat'", "With no flow open", '| "undo"',
)
_FLOW = (
    "FLOW CHANGE RULE.", "FLOW VALUES RULE.", "STEP ORDER RULE.", "RESULT PHRASE RULE.", "FIX RULE.",
    "UNDO RULE.", 'user: "top 10 customers"', 'user: "oops, revert the last change"', "STATEMENT RULE.",
    'user: "for us a late delivery is one that takes more than five days"', "SAVE RULE.",
    'user: "keep this as a catalog table called returns_per_week"',
)
_CHAT = (
    "Short-imperative rule.", "right after the app's line that the data question", "points back at the table(s) the reply",
    "A rejected change is no data answer", 'user: "and by region?"',
    'user: "sorteer op aantal"', 'user: "how many records join"', "confirms the app's question about building",
)
# what the note before the message carries, when it applies, is in no system message
_IN_THE_NOTE = (
    "FILE PATH RULE.", "EARLIER CHAT.", "earlier messages are left out", "names a file by its path",
    "STEPS RULE. ", "SELECTED NODES. ", "SELECTED STEP RULE. ", 'user: "join these on customer_id"',
    'user: "how many orders does this step keep?"',
)
_PAGE = ("SCHEMA PAGE RULE. ", 'user: "totaal per regio"', "in view: 1 schedule", "(page: a dashboard;")
_NO_FLOW = (
    "UNDO. With no flow open a message is never 'undo'", "(c) With no flow open", "'clean this table for me'",
    'user: "I think we first have to clean the data. Can you do this?"', "can you fix these issues (date is not a date)?",
)
_FLOW_CHAT = ('user: "Fix this issue"', 'user: "no, all regions"', "PICKED IDEA RULE.", 'user: "let\'s go with the third"')
_NO_FLOW_CHAT = ("(a) With no flow open", 'user: "Implement it in a flow"')


@pytest.mark.parametrize("chat", [True, False])
@pytest.mark.parametrize(
    ("has_flow", "page", "kinds", "flow", "no_flow", "on_page"),
    [
        (True, "designer", (), True, False, False),
        (True, "designer", ("table",), True, False, True),
        (True, None, (), True, False, True),
        (False, "designer", (), False, True, True),
        (False, "catalog", ("namespace",), False, True, True),
        (None, "designer", (), True, True, True),
    ],
)
def test_only_the_rules_that_can_apply_are_sent_and_an_unknown_fact_sends_them(
    has_flow: bool | None, page: str | None, kinds: tuple, flow: bool, no_flow: bool, on_page: bool, chat: bool
) -> None:
    prompt = intent_router.system_prompt(has_flow, page, kinds, chat)
    parts = [(_ALWAYS, True), (_FLOW, flow), (_NO_FLOW, no_flow), (_PAGE, on_page), (_CHAT, chat)]
    parts += [(_FLOW_CHAT, flow and chat), (_NO_FLOW_CHAT, no_flow and chat)]
    parts += [(("CONVERSATION RULE. The earlier turns",), no_flow or chat), (_IN_THE_NOTE, False)]
    for texts, sent in parts:
        assert {text: text in prompt for text in texts} == dict.fromkeys(texts, sent)
    assert "<<" not in prompt and "\n\n\n" not in prompt
    assert prompt.endswith("No prose outside the JSON.")


@pytest.mark.parametrize(
    ("has_flow", "page", "kinds"),
    [(True, "designer", ()), (True, "catalog", ("table",)), (False, "catalog", ()), (False, None, ()), (None, None, ())],
)
def test_what_a_chat_adds_comes_after_everything_a_first_message_gets(
    has_flow: bool | None, page: str | None, kinds: tuple
) -> None:
    first = intent_router.system_prompt(has_flow, page, kinds, chat=False)
    after_a_chat = intent_router.system_prompt(has_flow, page, kinds, chat=True)
    shape = intent_router._REPLY_SHAPE
    conversation = "CONVERSATION RULE. The earlier turns"

    assert first.endswith(shape) and after_a_chat.endswith(shape) and first.count(shape) == 1
    shared = first[: first.index(conversation)] if conversation in first else first[: -len(shape)]
    # the next message's instructions start with the first message's, so a provider reuses what it has read
    assert after_a_chat.startswith(shared)
    assert after_a_chat[len(shared) :].startswith("Short-imperative rule.")
    # with a flow open that is all of the first message but its closing reply shape
    if has_flow is True:
        assert len(shared) == len(first) - len(shape)
    # with no flow open the conversation rule's own part, which a first message gets too, is the only other part
    assert len(first) - len(shared) < 3_000 and len(shared) > 0.9 * len(first)
    # every chat-only part is in what the chat adds and in nothing a first message gets
    for text in (*_CHAT, *(_FLOW_CHAT if has_flow is not False else ()), *(_NO_FLOW_CHAT if has_flow is not True else ())):
        assert text in after_a_chat[len(shared) :] and text not in first


def test_an_example_that_moved_behind_the_chat_names_the_rule_it_is_for() -> None:
    added = intent_router.system_prompt()
    added = added[added.index("Short-imperative rule.") :]

    for header, example in (
        ("Examples for this rule:\n\nA: \"I'll add a manual_input.", "imperative confirms prior add_manual_input"),
        ("Data examples:\n\nuser: \"How much sales did we make last year?\"", 'user: "and by region?"'),
        ("Example for the BARE ORDER RULE:\n\n", 'user: "sorteer op aantal"'),
        ("Example for the FLOW CHANGE RULE:\n\n", 'user: "no, all regions"'),
        ("Examples for the NODE RULE:\n\n", "confirms the app's question about building"),
        ("Examples for the FIX RULE:\n\n", 'user: "Fix this issue"'),
    ):
        assert header in added and added.index(header) < added.index(example)
    # the rules these examples are for stay where a first message reads them
    first = intent_router.system_prompt(True, "designer", (), chat=False)
    for rule in ("BARE ORDER RULE.", "FLOW CHANGE RULE.", "NODE RULE.", "FIX RULE."):
        assert rule in first


@pytest.mark.asyncio
async def test_a_rule_about_a_line_of_the_note_goes_under_that_line_and_with_no_other() -> None:
    async def note(**facts: Any) -> str:
        provider = _FakeProvider(content=_payload("chat", 0.9, "..."))
        await classify_intent("how many rows does this step keep?", provider=provider, **facts)
        sent = provider.last_call_kwargs["messages"]
        for rule in (intent_router.STEPS_RULE, intent_router.SELECTED_NODES_RULE, intent_router.SELECTED_STEP_RULE):
            assert rule.strip() not in sent[0].content
        return sent[-2].content if len(sent) > 2 else ""

    def told(text: str) -> tuple[bool, bool, bool]:
        assert "\n\n\n" not in text and text == text.rstrip()
        rules = (intent_router.STEPS_RULE, intent_router.SELECTED_NODES_RULE, intent_router.SELECTED_STEP_RULE)
        return tuple(rule.strip() in text for rule in rules)

    designer = {"has_flow": True, "page_name": "designer"}
    # the context line says steps cannot be added: the rule about that line follows it
    locked = await note(**designer, steps_addable=False)
    assert told(locked) == (True, False, False)
    assert locked.index("steps cannot be added to the flow here.") < locked.index("STEPS RULE.")
    # it says they can, or says nothing about steps (a browser that does not tell): the rule's own words rule it out
    assert told(await note(**designer, steps_addable=True)) == (False, False, False)
    assert told(await note(**designer)) == (False, False, False)
    assert told(await note(has_flow=False, steps_addable=False)) == (False, False, False)
    # the page line says nodes are selected: both selection rules follow it, with their examples
    selected = await note(**designer, steps_addable=True, selected_nodes=2)
    assert told(selected) == (False, True, True)
    assert selected.index("2 nodes selected; in view") < selected.index("SELECTED NODES.")
    assert 'user: "join these on customer_id"' in selected and "a count of the selected step's output" in selected
    # a blank line parts a rule's examples from the rule after it
    assert '"an order for the two selected nodes of the open flow"}\n\nSELECTED STEP RULE.' in selected
    assert told(await note(**designer, steps_addable=False, selected_nodes=1)) == (True, True, True)
    # the line on attached files speaks of "those sources", so it follows the lines and not a rule's examples
    with_file = await note(**designer, steps_addable=True, selected_nodes=1, sources_in_context=1, files_in_context=1)
    assert with_file.index("no catalog item.\nOf those sources, 1 are attached files.") < with_file.index("SELECTED NODES.")
    # no flow said: the rule that needs an open flow goes too; said closed, it does not
    assert told(await note(page_name="designer", selected_nodes=1)) == (False, True, True)
    assert told(await note(has_flow=False, page_name="designer", selected_nodes=1)) == (False, True, False)
    # nothing selected, or a page whose line names no selection: the model is told of none, so no rule about one
    assert told(await note(**designer, selected_nodes=0)) == (False, False, False)
    assert told(await note(has_flow=True, page_name="catalog", selected_nodes=2)) == (False, False, False)
    assert told(await note(has_flow=True, selected_nodes=2)) == (False, False, False)


def test_every_rule_and_example_is_sent_when_nothing_is_known_and_the_system_messages_stay_few() -> None:
    whole = intent_router.system_prompt()
    assert whole == "".join(intent_router._PARTS[1::2])
    states = [
        (has_flow, page, kinds, chat)
        for has_flow in (True, False)
        for page in (("designer",) if has_flow else ("designer", "catalog", "dashboard-view", "home", None))
        for kinds in (((),) if has_flow else ((), ("table",), ("namespace", "flow")))
        for chat in (True, False)
    ]
    # what the browser can send: a flow is open only in the Designer
    sent = {intent_router.system_prompt(*state) for state in states}
    assert len(sent) == 4
    # and two starts: a system message after a chat begins as the first message's does
    shape = len(intent_router._REPLY_SHAPE)
    assert len({text[: 20_000] for text in sent}) == 2
    assert len({text[: -shape][: 28_000] for text in sent if "UNDO RULE." in text}) == 1
    assert all(len(intent_router.system_prompt(*state)) < 0.9 * len(whole) for state in states)


@pytest.mark.asyncio
async def test_what_changes_per_message_is_a_note_before_it_and_leaves_the_system_message_as_it_is() -> None:
    async def sent(message: str, **facts: Any) -> list[Message]:
        provider = _FakeProvider(content=_payload("chat", 0.9, "..."))
        history = [Message(role="user", content="hi"), Message(role="assistant", content="Hello.")]
        await classify_intent(
            message, provider=provider, history=history, has_flow=True, page_name="designer", **facts
        )
        return provider.last_call_kwargs["messages"]

    first = await sent("how many rows?", steps_addable=True)
    second = await sent(
        "read /data/a.csv", steps_addable=False, sources_in_context=2, files_in_context=1, selected_nodes=2
    )
    third = await sent("how many rows?", steps_addable=False, flow_output_available=True)

    assert first[0].content == second[0].content == third[0].content
    assert [m.role for m in second] == ["system", "user", "assistant", "user", "user"]
    assert (first[-1].content, second[-1].content) == ("how many rows?", "read /data/a.csv")
    assert second[-2].content.split("\n")[:3] == [
        "[App note]",
        "Context: a flow is open; tables in the chat's context: 2; steps cannot be added to the flow here.",
        "Page: the Designer, 2 nodes selected; in view: no catalog item.",
    ]
    assert "Of those sources, 1 are attached files." in second[-2].content
    assert intent_router.FILE_PATH_RULE in second[-2].content
    assert "FILE PATH RULE" not in first[-2].content and "FILE PATH RULE" not in third[-2].content
    assert "This overrides the STEPS RULE" in third[-2].content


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
        ("read data/products.csv and count the products", True),
        ("load s3://lake/sales/2024.parquet and total it", True),
        ("read products.csv", False),
        ("compare 2023 / 2024 totals in orders.csv", False),
        ("what is revenue / orders in orders.csv?", False),
        ("what is 3/4 of the orders?", False),
    ],
)
async def test_a_message_that_names_a_file_by_its_path_gets_the_file_path_rule_and_no_other_message_does(
    message: str, names: bool
) -> None:
    provider = _FakeProvider(content=_payload("build", 0.9, "..."))

    await classify_intent(message, provider=provider, has_flow=True, sources_in_context=2, files_in_context=2)

    sent = provider.last_call_kwargs["messages"]
    assert (intent_router.FILE_PATH_RULE in sent[-2].content) is names
    maybe = not names and (".csv" in message or "3/4" in message)
    assert (intent_router.MAYBE_FILE_PATH_RULE in sent[-2].content) is maybe
    assert sent[-2].content.count("it is 'build': the steps that read that file have to be made") == int(names or maybe)
    assert "FILE PATH RULE" not in sent[0].content and sent[-1].content == message


@pytest.mark.parametrize(
    ("message", "may"),
    [
        ("load my data/orders 2024.csv", True),
        ('read "data/my orders.csv"', True),
        ("read 'my data / orders'", True),
        ("load data/orders.jsonl", True),
        ("s3://lake/orders/ and total it", True),
        ("load the folder data/orders", True),
        ("load C:\\data and total it", True),
        ("read `sales\\june`", True),
        ("load my orders.csv", True),
        ("load orders 2024.xlsm", True),
        ("load june.yxdb", True),
        ("compare revenue/orders", True),
        ("compare revenue / orders", False),
        ("don't divide revenue / orders", False),
        ("total the amount per region", False),
        ("export it as .csv", False),
        ("", False),
    ],
)
def test_anything_that_can_be_a_path_sends_the_file_path_rule(message: str, may: bool) -> None:
    assert (intent_router._names_path(message) or intent_router._may_name_path(message)) is may


@pytest.mark.asyncio
async def test_a_message_that_may_name_a_path_is_not_told_that_it_does() -> None:
    async def note(message: str) -> str:
        provider = _FakeProvider(content=_payload("build", 0.9, "..."))
        await classify_intent(message, provider=provider, has_flow=True, sources_in_context=1, files_in_context=1)
        return provider.last_call_kwargs["messages"][-2].content

    may, sure, no = [await note(m) for m in ("load data/orders", "load data/orders.jsonl", "total per region")]
    assert "The message names a file by its path." not in may and "When the message names a file by its path and" in may
    assert "The message names a file by its path." in sure and "When the message names a file by its path and" not in sure
    assert may.count("FILE PATH RULE") == sure.count("FILE PATH RULE") == 1 and "FILE PATH RULE" not in no


@pytest.mark.asyncio
async def test_the_router_is_told_about_the_earlier_chat_only_when_part_of_it_is_not_shown() -> None:
    async def note(history: list[Message]) -> str:
        provider = _FakeProvider(content=_payload("build", 0.9, "..."))
        await classify_intent("build it", history=history, provider=provider, has_flow=True, steps_addable=True)
        sent = provider.last_call_kwargs["messages"]
        assert "still 'build'.)" not in sent[0].content
        return sent[-2].content

    said = [Message(role="user", content="what could I make?"), Message(role="assistant", content="A total per city.")]
    long_reply = [said[0], Message(role="assistant", content="w" * (HISTORY_TURN_CHARS + 1))]
    many = [Message(role="user", content="w" * 900)] * 40

    assert "not shown" not in await note(said) and "left out" not in await note(said)
    assert "(Some earlier messages are cut short. A message that points at something not shown here was about what " in (
        await note(long_reply)
    )
    left_out = await note(many)
    assert "earlier messages are left out. A message that points at something not shown here was about one of " in left_out
    assert left_out.endswith("an order to build it is still 'build'.)")


def test_the_examples_of_the_scoped_rules_are_not_the_requests_the_route_tests_send() -> None:
    whole = intent_router.system_prompt() + intent_router.FILE_PATH_RULE + intent_router.MAYBE_FILE_PATH_RULE
    whole += intent_router.STEPS_RULE
    whole += intent_router.SELECTED_NODES_RULE + intent_router.SELECTED_STEP_RULE
    for copied in (
        'user: "Naming rule: money columns end in _eur"',
        'user: "Decision: a high-value order',
        "products.csv and count the products per category",
        "undo that broken step",
        'user: "do the second one"',
        "you could filter the open orders out, total the amount per region or count them per status",
        "sales_per_month",
        "zet dit in de catalogus",
    ):
        assert copied not in whole


def test_a_rejected_change_is_shown_in_the_example_as_the_router_reads_it() -> None:
    from flowfile_core.ai.memory import joined

    staged = Message(role="assistant", content="I staged a change to the flow.")
    [turn] = joined([staged, Message(role="user", content="[Rejected]")])

    assert f'A: "{turn.content}"\nuser: "how many orders does this step keep?"' in intent_router.SELECTED_STEP_RULE
    assert 'user: "[Rejected]"' not in intent_router.system_prompt() + intent_router.SELECTED_STEP_RULE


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
    ("message", "names"),
    [
        ("read ./data/orders.csv", True),
        ("read ../orders.csv", True),
        ("read data/orders.csv", True),
        ("read data\\orders.csv", True),
        ("data/products.csv", True),
        ("read https://example.com/data/orders.csv", True),
        ("load s3://lake/sales/2024.parquet", True),
        ("load gs://lake/sales.csv and abfss://c@acc.dfs.core.windows.net/x/y.parquet", True),
        ("read (data/orders.json)", True),
        ("read products.csv", False),
        ("read s3://lake/sales/", False),
        ("see https://example.com/docs and read orders.csv", False),
        ("what is revenue/orders in orders.csv?", False),
        ("the km/h values in speeds.csv", False),
        ("read data/orders.docx", False),
    ],
)
def test_a_path_from_the_working_folder_or_an_address_is_a_path_and_a_bare_file_name_is_not(
    message: str, names: bool
) -> None:
    assert intent_router._names_path(message) is names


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


@pytest.mark.parametrize(
    "part", ["\t\\\\", " /a", '"/a', " c:/", " ~/", " /a.csvx", "/ ", ".csv", " a/b", "a/", "x/.cs "]
)
def test_a_long_hostile_message_is_read_for_a_path_quickly(part: str) -> None:
    message = "\t/ " + part * 100_000
    started = time.perf_counter()
    intent_router._names_path(message)
    intent_router._may_name_path(message)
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
