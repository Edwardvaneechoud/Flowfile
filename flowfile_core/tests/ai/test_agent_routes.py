""":mod:`flowfile_core.ai.agent_routes` tests.

Cases:

* ``test_start_streams_planner_events`` — happy path; SSE body carries
  ``event: complete`` with a ``diff_id`` payload.
* ``test_start_404_unknown_provider`` — bogus provider name → 404.
* ``test_start_404_missing_flow`` — flow_id with no registered flow → 404.
* ``test_start_409_unconfigured`` — provider raises ``ProviderNotConfiguredError`` → 409.
* ``test_start_422_provider_no_tools`` — patched provider with
  ``supports_tools=False`` → 422.
* ``test_start_422_session_id_collision`` — session_id reused → 422.
* ``test_resume_continue_streams`` — paused-drift session resume → SSE.
* ``test_resume_discard_returns_json`` — pop session, return JSON.
* ``test_resume_409_not_paused`` — running session can't resume → 409.
* ``test_resume_404_unknown_session`` — bogus id → 404.
* ``test_resume_404_cross_user`` — owned by user 2, called by user 1 → 404
  (no leak).
* ``test_abort_idempotent_on_completed`` — abort on completed session
  returns 200 with the recorded final state.
* ``test_abort_404_unknown`` — bogus session_id → 404.
* ``test_get_state_404_unknown`` — bogus session_id → 404.
* ``test_get_state_returns_snapshot`` — start a session, GET → status
  snapshot, no internal messages list.
* ``test_503_when_feature_flag_off`` — toggle FF off → 503 across all
  routes.
"""

from __future__ import annotations

import asyncio
import itertools
import json
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from flowfile_core import flow_file_handler, main
from flowfile_core.ai import agent_routes as agent_routes_module
from flowfile_core.ai import call as call_module
from flowfile_core.ai import sessions
from flowfile_core.ai.agents.planner.messages import _build_initial_messages
from flowfile_core.ai.byok import ProviderNotConfiguredError
from flowfile_core.ai.memory import ASK_WHEN_MISSING, LATER_CHARS
from flowfile_core.ai.providers import LOCAL_PROVIDER_ID
from flowfile_core.ai.providers.base import ChatResponse, Message, ToolCall, Usage
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.auth.models import User as PydanticUser
from flowfile_core.configs.settings import FEATURE_FLAG_AI
from flowfile_core.database.connection import get_db_context
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
from flowfile_core.schemas import input_schema, schemas
from tests.ai.fake_providers import ScriptedProvider

# Test helpers


def _flow_settings(flow_id: int = 1) -> schemas.FlowSettings:
    return schemas.FlowSettings(
        flow_id=flow_id,
        execution_mode="Performance",
        execution_location="local",
        path="/tmp/test_w40_routes",
    )


def _add_orders(flow: FlowGraph, node_id: int = 1) -> None:
    raw = input_schema.NodeManualInput(
        flow_id=flow.flow_id,
        node_id=node_id,
        raw_data_format=input_schema.RawData(
            columns=[
                input_schema.MinimalFieldInfo(name="region", data_type="String"),
            ],
            data=[["EU", "US"]],
        ),
    )
    flow.add_manual_input(raw)
    flow.get_node(node_id).get_predicted_schema()


def _flow_with_orders(flow_id: int = 1) -> FlowGraph:
    flow = FlowGraph(flow_settings=_flow_settings(flow_id), name="w40_routes_test")
    _add_orders(flow)
    return flow


class _FakeProvider:
    """Scripted-response provider matching the planner contract."""

    name = "anthropic"
    model = "fake"
    supports_tools = True
    supports_streaming = True

    def __init__(self, tool_calls_per_step: list[list[ToolCall]] | None = None) -> None:
        self._steps = list(tool_calls_per_step or [])
        # Append a final "stop" turn so the loop terminates.
        self._steps.append([])

    async def chat(self, *_a: Any, **_kw: Any) -> ChatResponse:
        if not self._steps:
            return ChatResponse(model=self.model, content="done", tool_calls=[], finish_reason="stop", usage=Usage())
        tool_calls = self._steps.pop(0)
        return ChatResponse(
            model=self.model,
            content=None,
            tool_calls=tool_calls,
            finish_reason="tool_calls" if tool_calls else "stop",
            usage=Usage(),
        )

    def stream(self, *_a: Any, **_kw: Any) -> AsyncIterator:
        raise AssertionError("planner uses chat() only")


@pytest.fixture
def authed_client() -> Iterator[TestClient]:
    fake = PydanticUser(id=1, username="local_user")
    main.app.dependency_overrides[get_current_active_user] = lambda: fake
    try:
        yield TestClient(main.app)
    finally:
        main.app.dependency_overrides.pop(get_current_active_user, None)


@pytest.fixture
def registered_flow() -> Iterator[FlowGraph]:
    flow = _flow_with_orders()
    flow_file_handler._flows[flow.flow_id] = flow
    flow_file_handler._register_user_session(1, flow.flow_id)
    try:
        yield flow
    finally:
        flow_file_handler._flows.pop(flow.flow_id, None)


@pytest.fixture(autouse=True)
def _reset() -> Iterator[None]:
    sessions.clear_for_tests()
    yield
    sessions.clear_for_tests()


@pytest.fixture
def patch_provider(monkeypatch: pytest.MonkeyPatch) -> Iterator[_FakeProvider]:
    """Patch ``agent_routes.resolve`` with a fake."""
    fake = _FakeProvider()

    def _factory(*_a: Any, **_kw: Any) -> _FakeProvider:
        return fake

    monkeypatch.setattr(agent_routes_module, "resolve", _factory)
    yield fake


def _filter_args() -> dict[str, Any]:
    return {
        "filter_input": {
            "filter_type": "advanced",
            "advanced_filter": "[region]=='EU'",
        },
    }


# Start


def test_start_streams_planner_events(
    authed_client: TestClient,
    registered_flow: FlowGraph,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _FakeProvider(
        tool_calls_per_step=[[ToolCall(id="t1", name="flowfile.graph.add_filter", arguments=_filter_args())]]
    )
    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: fake)

    response = authed_client.post(
        "/ai/agent/start",
        json={
            "flow_id": 1,
            "prompt": "filter to EU",
            "surface": "agent_complex",
            "provider": "anthropic",
        },
    )
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    body = response.text
    assert "event: tool_call_proposed" in body
    assert "event: tool_call_staged" in body
    assert "event: complete" in body


def test_start_404_unknown_provider(authed_client: TestClient, registered_flow: FlowGraph) -> None:
    response = authed_client.post(
        "/ai/agent/start",
        json={
            "flow_id": 1,
            "prompt": "filter",
            "provider": "imaginary",
        },
    )
    assert response.status_code == 404
    assert "imaginary" in response.json()["detail"]


def test_start_404_missing_flow(authed_client: TestClient) -> None:
    response = authed_client.post(
        "/ai/agent/start",
        json={
            "flow_id": 9999,
            "prompt": "filter",
            "provider": "anthropic",
        },
    )
    assert response.status_code == 404


def test_start_409_unconfigured(
    authed_client: TestClient,
    registered_flow: FlowGraph,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _raise(*_a: Any, **_kw: Any) -> None:
        raise ProviderNotConfiguredError("anthropic")

    monkeypatch.setattr(call_module, "get_configured_provider", _raise)
    response = authed_client.post(
        "/ai/agent/start",
        json={
            "flow_id": 1,
            "prompt": "filter",
            "provider": "anthropic",
        },
    )
    assert response.status_code == 409


def test_start_422_provider_no_tools(
    authed_client: TestClient,
    registered_flow: FlowGraph,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _FakeProvider()
    fake.supports_tools = False  # type: ignore[assignment]
    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: fake)

    response = authed_client.post(
        "/ai/agent/start",
        json={
            "flow_id": 1,
            "prompt": "filter",
            "provider": "anthropic",
        },
    )
    assert response.status_code == 422
    assert "tool-calling" in response.json()["detail"].lower()


def test_start_persists_selected_node_ids_on_session(
    authed_client: TestClient,
    registered_flow: FlowGraph,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``selected_node_ids`` round-trips through ``AgentStartRequest``
    onto ``AgentSession.selected_node_ids``. Pre-allocates a session_id so we
    can read the session record back without racing the SSE stream."""
    fake = _FakeProvider(
        tool_calls_per_step=[[ToolCall(id="t1", name="flowfile.graph.add_filter", arguments=_filter_args())]]
    )
    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: fake)

    response = authed_client.post(
        "/ai/agent/start",
        json={
            "flow_id": 1,
            "prompt": "filter to EU",
            "surface": "agent_complex",
            "provider": "anthropic",
            "session_id": "w57-selected-roundtrip",
            "selected_node_ids": [1, 2],
        },
    )
    assert response.status_code == 200
    # Drain so the registration + first events have run.
    response.text  # noqa: B018
    session = sessions.get_session("w57-selected-roundtrip", user_id=1)
    assert session is not None
    assert session.selected_node_ids == [1, 2]
    # Pinned defaults to empty until it is wired up.
    assert session.pinned_node_ids == []


def test_start_defaults_selected_node_ids_to_empty_when_omitted(
    authed_client: TestClient,
    registered_flow: FlowGraph,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """omitting ``selected_node_ids`` defaults to ``[]`` rather than
    raising; the field is optional on the wire."""
    fake = _FakeProvider(
        tool_calls_per_step=[[ToolCall(id="t1", name="flowfile.graph.add_filter", arguments=_filter_args())]]
    )
    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: fake)

    response = authed_client.post(
        "/ai/agent/start",
        json={
            "flow_id": 1,
            "prompt": "filter to EU",
            "surface": "agent_complex",
            "provider": "anthropic",
            "session_id": "w57-selected-default",
        },
    )
    assert response.status_code == 200
    response.text  # noqa: B018
    session = sessions.get_session("w57-selected-default", user_id=1)
    assert session is not None
    assert session.selected_node_ids == []


def test_start_omitted_max_steps_uses_session_default(
    authed_client: TestClient,
    registered_flow: FlowGraph,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Omitting ``max_steps`` leaves the session at the default 32 and marks it
    non-explicit (so plan auto-scaling stays enabled)."""
    fake = _FakeProvider(
        tool_calls_per_step=[[ToolCall(id="t1", name="flowfile.graph.add_filter", arguments=_filter_args())]]
    )
    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: fake)

    response = authed_client.post(
        "/ai/agent/start",
        json={
            "flow_id": 1,
            "prompt": "filter to EU",
            "surface": "agent_complex",
            "provider": "anthropic",
            "session_id": "max-steps-default",
        },
    )
    assert response.status_code == 200
    response.text  # noqa: B018
    session = sessions.get_session("max-steps-default", user_id=1)
    assert session is not None
    assert session.max_steps == 32
    assert session.max_steps_explicit is False


def test_start_explicit_max_steps_is_respected_and_marked(
    authed_client: TestClient,
    registered_flow: FlowGraph,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A caller-supplied ``max_steps`` is stored verbatim and flagged explicit
    so it becomes a hard ceiling (no plan auto-scale past it)."""
    fake = _FakeProvider(
        tool_calls_per_step=[[ToolCall(id="t1", name="flowfile.graph.add_filter", arguments=_filter_args())]]
    )
    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: fake)

    response = authed_client.post(
        "/ai/agent/start",
        json={
            "flow_id": 1,
            "prompt": "filter to EU",
            "surface": "agent_complex",
            "provider": "anthropic",
            "session_id": "max-steps-explicit",
            "max_steps": 12,
        },
    )
    assert response.status_code == 200
    response.text  # noqa: B018
    session = sessions.get_session("max-steps-explicit", user_id=1)
    assert session is not None
    assert session.max_steps == 12
    assert session.max_steps_explicit is True


def test_start_422_session_id_collision(
    authed_client: TestClient,
    registered_flow: FlowGraph,
    patch_provider: _FakeProvider,
) -> None:
    snap = sessions.capture_graph_snapshot(registered_flow)
    sessions.register_session(
        sessions.AgentSession(
            session_id="taken-id",
            flow_id=1,
            user_id=1,
            user_prompt="prior",
            provider_name="anthropic",
            snapshot=snap,
        )
    )
    response = authed_client.post(
        "/ai/agent/start",
        json={
            "flow_id": 1,
            "prompt": "filter",
            "provider": "anthropic",
            "session_id": "taken-id",
        },
    )
    assert response.status_code == 422


def test_start_with_another_persons_session_id_answers_404(
    authed_client: TestClient,
    registered_flow: FlowGraph,
    patch_provider: _FakeProvider,
) -> None:
    snap = sessions.capture_graph_snapshot(registered_flow)
    sessions.register_session(
        sessions.AgentSession(
            session_id="someone-elses-id",
            flow_id=1,
            user_id=2,
            user_prompt="prior",
            provider_name="anthropic",
            snapshot=snap,
        )
    )
    response = authed_client.post(
        "/ai/agent/start",
        json={"flow_id": 1, "prompt": "filter", "provider": "anthropic", "session_id": "someone-elses-id"},
    )
    assert response.status_code == 404
    assert response.json()["detail"] == "Unknown session_id 'someone-elses-id'"


class _RecordingProvider(_FakeProvider):
    def __init__(self) -> None:
        super().__init__()
        self.seen: list[str] = []

    async def chat(self, messages: Any, *_a: Any, **_kw: Any) -> ChatResponse:
        self.seen.extend(str(m.content or "") for m in messages)
        return await super().chat()


def test_a_followup_without_the_switch_sends_no_rows_the_start_was_allowed_to_send(
    authed_client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    flow = FlowGraph(flow_settings=_flow_settings(), name="followup_switch")
    flow.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=1,
            node_id=1,
            raw_data_format=input_schema.RawData(
                columns=[input_schema.MinimalFieldInfo(name="name", data_type="String")], data=[["ROWCANARY-71"]]
            ),
        )
    )
    flow_file_handler._flows[1] = flow
    flow_file_handler._register_user_session(1, 1)
    provider = _RecordingProvider()
    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: provider)
    sess = sessions.AgentSession(
        session_id="followup-switch",
        flow_id=1,
        user_id=1,
        user_prompt="sort it",
        surface="agent_complex",
        provider_name="anthropic",
        send_values=True,
        snapshot=sessions.capture_graph_snapshot(flow),
        status="completed",
    )
    sess.messages = _build_initial_messages(flow, sess)
    assert "ROWCANARY-71" in sess.messages[1].content
    sessions.register_session(sess)
    try:
        response = authed_client.post(
            "/ai/agent/followup-switch/followup", json={"action": "user_message", "message": "also sort it"}
        )
    finally:
        flow_file_handler._flows.pop(1, None)
    assert response.status_code == 200, response.text
    assert provider.seen and not any("ROWCANARY-71" in text for text in provider.seen)
    assert sessions.get_session("followup-switch").send_values is False


def test_a_followup_after_the_switch_goes_off_sends_no_earlier_tool_reply_or_chat_turn(
    authed_client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    flow = FlowGraph(flow_settings=_flow_settings(), name="followup_off")
    flow_file_handler._flows[1] = flow
    flow_file_handler._register_user_session(1, 1)
    provider = _RecordingProvider()
    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: provider)
    sess = sessions.AgentSession(
        session_id="followup-off",
        flow_id=1,
        user_id=1,
        user_prompt=(
            "The user previously had this chat conversation in the AI drawer:\n\n"
            "Assistant: The name column holds CHATCANARY-5.\n\n---\n\n"
            "User's latest message: add a filter\n\nUse the conversation above as the context for what to build."
        ),
        surface="agent_complex",
        provider_name="anthropic",
        send_values=True,
        snapshot=sessions.capture_graph_snapshot(flow),
        status="completed",
    )
    sess.messages = [
        *_build_initial_messages(flow, sess),
        Message(role="assistant", tool_calls=[ToolCall(id="t1", name="flowfile.graph.add_filter", arguments={})]),
        Message(role="tool", tool_call_id="t1", name="flowfile.graph.add_filter", content="Sample: name='LIVECANARY'"),
    ]
    sessions.register_session(sess)
    try:
        response = authed_client.post(
            "/ai/agent/followup-off/followup",
            json={"action": "user_message", "message": "also sort it", "send_values": False},
        )
    finally:
        flow_file_handler._flows.pop(1, None)
    assert response.status_code == 200, response.text
    sent = "\n".join(provider.seen)
    assert "also sort it" in sent and "add a filter" in sent
    assert "LIVECANARY" not in sent and "CHATCANARY" not in sent


def test_the_agent_is_told_to_ask_when_the_chat_held_a_reply_it_may_not_read_or_an_answer_shown_on_a_card(
    authed_client: TestClient, registered_flow: FlowGraph, monkeypatch: pytest.MonkeyPatch
) -> None:
    def asked(history: list[dict[str, str]], send_values: bool) -> str:
        provider = _RecordingProvider()
        monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: provider)
        body = {"flow_id": 1, "prompt": "sort it", "surface": "agent_complex", "provider": "anthropic"}
        response = authed_client.post("/ai/agent/start", json={**body, "history": history, "send_values": send_values})
        assert response.status_code == 200, response.text
        sessions.clear_for_tests()
        return "\n".join(provider.seen)

    words = {"role": "user", "content": "what is in here?"}
    reply = {"role": "assistant", "content": "Orders per region."}
    card = {"role": "assistant", "content": "I answered that from the data."}

    whole = asked([words, reply], send_values=True)
    assert "Assistant: Orders per region." in whole and ASK_WHEN_MISSING not in whole
    kept_back = asked([words, reply], send_values=False)
    assert "Orders per region." not in kept_back and ASK_WHEN_MISSING in kept_back
    assert ASK_WHEN_MISSING in asked([words, card], send_values=True)


def test_a_followup_is_told_to_ask_when_the_chat_since_its_run_held_a_reply_it_may_not_read(
    authed_client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    said_since_the_run = [
        {"role": "user", "content": "sort it"},
        {"role": "user", "content": "what is in here?"},
        {"role": "assistant", "content": "Orders per region."},
    ]

    def asked(send_values: bool) -> str:
        flow = FlowGraph(flow_settings=_flow_settings(), name="followup_unseen")
        flow_file_handler._flows[1] = flow
        flow_file_handler._register_user_session(1, 1)
        provider = _RecordingProvider()
        monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: provider)
        sess = sessions.AgentSession(
            session_id="followup-unseen",
            flow_id=1,
            user_id=1,
            user_prompt="sort it",
            own_words="sort it",
            surface="agent_complex",
            provider_name="anthropic",
            send_values=send_values,
            snapshot=sessions.capture_graph_snapshot(flow),
            status="completed",
        )
        sess.messages = _build_initial_messages(flow, sess)
        sessions.register_session(sess)
        body = {"action": "user_message", "message": "also filter it", "send_values": send_values}
        try:
            response = authed_client.post(
                "/ai/agent/followup-unseen/followup", json={**body, "history": said_since_the_run}
            )
        finally:
            flow_file_handler._flows.pop(1, None)
            sessions.clear_for_tests()
        assert response.status_code == 200, response.text
        return "\n".join(provider.seen)

    ask_since = "you cannot see here or above, say so and ask what it was"
    whole = asked(send_values=True)
    assert "This was said in the chat since your last run began" in whole
    assert "Assistant: Orders per region." in whole and ask_since not in whole
    kept_back = asked(send_values=False)
    assert "This was said in the chat since your last run began" in kept_back
    assert "Orders per region." not in kept_back and ask_since in kept_back


# The chat of a run of several calls


DEFINITION = "Money columns end in _eur."


def _long_chat(exchanges: int = 30) -> list[dict[str, str]]:
    turns = [{"role": "user", "content": DEFINITION}, {"role": "assistant", "content": "Understood. " + "r" * 1_000}]
    for i in range(1, exchanges):
        turns.append({"role": "user", "content": f"What does column number {i} hold, and is it ever empty?"})
        turns.append({"role": "assistant", "content": f"REPLY {i}: " + "r" * 1_000})
    return turns


def _tool(name: str, args: dict[str, Any], call_id: str) -> tuple[None, list[ToolCall]]:
    return None, [ToolCall(id=call_id, name=name, arguments=args)]


def _staged_run() -> list[Any]:
    """Plan, input, settings, classify, verify and the closing reply: the plan's step needs no classify call."""
    plan = "## Proposed changes\n\n1. filter \u2014 keep the EU rows\n"
    return [
        _tool("flowfile.meta.emit_plan", {"plan": plan, "rationale": "the plan"}, "a"),
        _tool("flowfile.meta.pick_upstream", {"upstream_node_ids": [1], "rationale": "x"}, "b"),
        _tool("flowfile.graph.add_filter", _filter_args(), "c"),
        _tool("flowfile.meta.classify_intent", {"op_kind": "other", "rationale": "All done."}, "d"),
        _tool("flowfile.meta.verify_completion", {"is_complete": True, "rationale": "All done."}, "e"),
    ]


def _single_shot_run() -> list[Any]:
    add = {"depending_on_id": 1, **_filter_args()}
    look = [_tool("flowfile.schema.read_node_preview", {"node_id": 1}, f"l{i}") for i in range(2)]
    return [*look, _tool("flowfile.graph.add_filter", add, "f"), "Done."]


def _calls(
    client: TestClient, monkeypatch: pytest.MonkeyPatch, replies: list[Any], **body: Any
) -> list[tuple[str, str]]:
    """The surface and the first user message of every call of a run that answers with ``replies``. The call that
    fills in the settings shares its surface with the one that picks the input, so its message tells them apart."""
    provider = ScriptedProvider(replies)
    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: provider)
    monkeypatch.setattr(agent_routes_module, "_takes_one_call", lambda *_a, **_kw: False)
    sent = {"flow_id": 1, "prompt": "keep the EU rows", "provider": "openai", "send_values": True, **body}
    response = client.post("/ai/agent/start", json=sent)
    assert response.status_code == 200 and "event: complete" in response.text, response.text
    sessions.clear_for_tests()
    texts = [call[1].content for call in provider.calls]
    fills = [text.startswith("## Your task") for text in texts]
    return [
        ("staged_fill_settings" if fill else surface, text)
        for surface, fill, text in zip(provider.surfaces, fills, texts, strict=True)
    ]


def _requests(client: TestClient, monkeypatch: pytest.MonkeyPatch, replies: list[Any], **body: Any) -> list[str]:
    return [text for _surface, text in _calls(client, monkeypatch, replies, **body)]


_WRITING_CALLS = {"staged_pick_upstream", "staged_fill_settings", "staged_modify"}
"""The calls that settle what a plan leaves out: the input and the settings."""


def test_only_the_call_that_plans_reads_the_whole_chat_and_the_later_ones_what_they_need(
    authed_client: TestClient, registered_flow: FlowGraph, monkeypatch: pytest.MonkeyPatch
) -> None:
    extra = {"surface": "agent_staged", "verify_plan_completion": True}
    plain = _calls(authed_client, monkeypatch, _staged_run(), **extra)
    after = _calls(authed_client, monkeypatch, _staged_run(), history=_long_chat(), **extra)

    assert [call[0] for call in plain] == [call[0] for call in after] and len(plain) >= 4
    assert "REPLY 2: " in after[0][1] and len(after[0][1]) > len(plain[0][1]) + 20_000
    for (_, alone), (call, with_chat) in zip(plain[1:], after[1:], strict=True):
        reads_replies = call in _WRITING_CALLS
        assert DEFINITION in with_chat and "keep the EU rows" in with_chat
        assert len(with_chat) < len(alone) + (LATER_CHARS + 1_500 if reads_replies else 3_000)
        assert ("REPLY 29: " in with_chat) is reads_replies


def test_single_shot_sends_the_whole_chat_with_every_call_so_each_starts_as_the_one_before_it(
    authed_client: TestClient, registered_flow: FlowGraph, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A provider that caches bills a repeated start at its lower price; a chat cut for the later calls was new text
    to it, and cost 28% more a run after 30 exchanges. A follow-up goes on from the run before it."""
    provider = ScriptedProvider(_single_shot_run())
    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: provider)
    monkeypatch.setattr(agent_routes_module, "_takes_one_call", lambda *_a, **_kw: False)
    chat = _long_chat()
    start = {"flow_id": 1, "prompt": "keep the EU rows", "surface": "agent_complex", "provider": "openai"}
    ids = {"session_id": "whole-chat", "send_values": True, "history": chat}
    assert authed_client.post("/ai/agent/start", json={**start, **ids}).status_code == 200
    ran = len(provider.calls)

    since = [{"role": "user", "content": "keep the EU rows"}, {"role": "assistant", "content": "I staged a change."}]
    provider.replies = [_tool("flowfile.schema.read_node_preview", {"node_id": 1}, "p"), "Nothing to add."]
    body = {"action": "user_message", "message": "keep the big ones", "send_values": True, "history": [*chat, *since]}
    assert authed_client.post("/ai/agent/whole-chat/followup", json=body).status_code == 200

    calls = provider.calls
    assert ran >= 4 and len(calls) == ran + 2 and "REPLY 2: " in calls[0][1].content
    assert calls[ran][-1].content.endswith("keep the big ones")
    for before, after in itertools.pairwise(calls):
        assert after[: len(before)] == before


@pytest.mark.parametrize("change", ["the switch goes off", "a column is kept back"])
def test_a_single_shot_followup_after_values_may_not_go_sends_no_earlier_reply_that_held_them(
    authed_client: TestClient, registered_flow: FlowGraph, monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    provider = ScriptedProvider(_single_shot_run())
    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: provider)
    asked = {"role": "user", "content": "what is in here?"}
    chat = [asked, {"role": "assistant", "content": "The region column holds CHATCANARY-5.", "values": True}]
    start = {"flow_id": 1, "prompt": "keep the EU rows", "surface": "agent_complex", "provider": "openai"}
    ids = {"session_id": "values-stop", "send_values": True, "history": chat}
    assert authed_client.post("/ai/agent/start", json={**start, **ids}).status_code == 200
    ran = len(provider.calls)
    assert all("CHATCANARY" in str(call) for call in provider.calls)

    kept = change == "a column is kept back"
    if kept:
        monkeypatch.setattr(agent_routes_module, "kept_columns", lambda *_a: {"region"})
    provider.replies = _single_shot_run()
    since = [{"role": "user", "content": "keep the EU rows"}, {**chat[1], "content": "Its region is CHATCANARY-6."}]
    body = {"action": "user_message", "message": "now sort it", "send_values": kept, "history": [*chat, *since]}
    assert authed_client.post("/ai/agent/values-stop/followup", json=body).status_code == 200

    assert len(provider.calls) > ran + 1
    for call in map(str, provider.calls[ran:]):
        assert "CHATCANARY" not in call
        assert all(words in call for words in ("what is in here?", "keep the EU rows", "now sort it"))


FORMULA = 'if [region] = "EU" then 137.5 * 0.83 else 4.25 endif'
_FORMULA_PLAN = "## Proposed changes\n\n1. formula \u2014 add the fee of each region\n"


@pytest.mark.parametrize("surface", ["agent_staged", "agent_live"])
@pytest.mark.parametrize(("exchanges", "words"), [(1, 0), (30, 0), (20, 500)])
@pytest.mark.parametrize("change", ["add", "modify"])
def test_the_calls_that_write_after_a_plan_read_the_formula_the_assistant_gave(
    authed_client: TestClient,
    registered_flow: FlowGraph,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
    exchanges: int,
    words: int,
    surface: str,
) -> None:
    """A plan holds no expression, so "do it" after a reply that gave one left the model to invent the numbers, also
    when the person's own words (``words`` more in each of their turns) fill the room of a later call."""
    more = " Keep that one as it is. " + "o" * words if words else ""
    history = [
        *({**turn, "content": turn["content"] + more * (turn["role"] == "user")} for turn in _long_chat(exchanges)),
        {"role": "user", "content": "How do I work out the fee?"},
        {"role": "assistant", "content": f"{'It depends on the region. ' * 22}Formula step: {FORMULA}"},
    ]
    add = [
        _tool("flowfile.meta.pick_upstream", {"upstream_node_ids": [1], "rationale": "x"}, "b"),
        _tool("flowfile.graph.add_formula", {"function": FORMULA, "output_column_name": "fee"}, "c"),
    ]
    modify = [_tool("flowfile.meta.classify_intent", {"op_kind": "modify", "rationale": "x"}, "b"), "Changed."]
    plan = _FORMULA_PLAN if change == "add" else _FORMULA_PLAN.replace("1. formula", "1. modify manual_input#1")
    replies = [
        _tool("flowfile.meta.emit_plan", {"plan": plan, "rationale": "the plan"}, "a"),
        *(add if change == "add" else modify),
        _tool("flowfile.meta.classify_intent", {"op_kind": "other", "rationale": "All done."}, "d"),
    ]

    first, *later = _calls(authed_client, monkeypatch, replies, surface=surface, prompt="do it", history=history)

    wrote = {"staged_pick_upstream", "staged_fill_settings"} if change == "add" else {"staged_modify"}
    assert FORMULA not in plan and FORMULA in first[1]
    assert wrote <= {call for call, _ in later}
    for call, text in later:
        assert (FORMULA in text) is (call in _WRITING_CALLS or exchanges == 1), call
        assert len(text) < LATER_CHARS + 2_500


_IDEAS = "Three ideas:\n" + "\n".join(f"{i}. IDEA {i}: " + "a total per region " * 9 for i in (1, 2, 3))
_ORDERS = [
    {"role": role, "content": content}
    for i in range(30)
    for role, content in (
        ("user", f"Rename column c{i} to amount_{i} and keep only the rows where it is filled in, please."),
        ("assistant", "I staged a change to the flow. It adds a select and a filter. " + "d" * 150),
    )
]
_LONG_REPLIES = [
    {"role": role, "content": content}
    for i in range(12)
    for role, content in (("user", f"And column {i}, does it look right?"), ("assistant", f"TALK {i}. " + "t" * 900))
]
_SHORT_ORDERS = [
    {"role": role, "content": content}
    for i in range(8)
    for role, content in (("user", f"Rename c{i} to amount_{i}."), ("assistant", "I staged a change to the flow."))
]
_LISTS = [
    turn
    for i in (1, 2)
    for turn in (
        {"role": "user", "content": f"What is in table {i}?"},
        {"role": "assistant", "content": f"TABLE {i} " + "t" * 1_490 + "\n" + "\n".join(f"- T{i} {n} " + "c" * 58 for n in range(50))},
    )
]  # fmt: skip


@pytest.mark.parametrize(
    ("surface", "run", "extra"),
    [("agent_staged", "staged", {"skip_plan": True, "verify_plan_completion": True}), ("agent_complex", "single", {})],
)
@pytest.mark.parametrize(
    ("prompt", "chat", "settled"),
    [
        (
            "apply the margin formula you gave me",
            [("user", "How do I work out margin?"), ("assistant", "Use ([price]-[cost])*0.8137."), ("user", "Common?"), ("assistant", "Yes.")],
            "([price]-[cost])*0.8137",
        ),
        ("keep the big ones", [("user", "Big means 731 or more."), ("assistant", "Noted."), *_ORDERS], "Big means 731 or more."),
        ("keep the big ones", [("user", "Big means 731 or more."), ("assistant", "Noted."), *_SHORT_ORDERS, *_LISTS], "Big means 731 or more."),
        (
            "build that second idea",
            [("user", "ideas?"), ("assistant", _IDEAS), ("user", "checks?"), ("assistant", "1. nulls\n2. doubles"), *_LONG_REPLIES],
            "2. IDEA 2",
        ),
    ],
)  # fmt: skip
def test_every_call_of_a_run_without_a_plan_reads_what_the_chat_settled_for_the_request(
    authed_client: TestClient,
    registered_flow: FlowGraph,
    monkeypatch: pytest.MonkeyPatch,
    surface: str,
    run: str,
    extra: dict[str, Any],
    prompt: str,
    chat: list[Any],
    settled: str,
) -> None:
    """The first call names only the kind of step, so what the request points at has to reach the call that fills in
    the settings too: a formula two replies back, a word's meaning given first, a list with a newer one after it."""
    staged = [
        _tool("flowfile.meta.classify_intent", {"op_kind": "add", "rationale": "x"}, "a"),
        _tool("flowfile.meta.pick_node_type", {"node_type": "filter", "rationale": "x"}, "b"),
        *_staged_run()[1:],
    ]
    history = [turn if isinstance(turn, dict) else {"role": turn[0], "content": turn[1]} for turn in chat]

    replies = staged if run == "staged" else _single_shot_run()
    texts = _requests(authed_client, monkeypatch, replies, surface=surface, prompt=prompt, history=history, **extra)

    assert len(texts) >= 4 and all(settled in text for text in texts)
    if run == "staged":
        assert max(map(len, texts[1:])) < LATER_CHARS + 2_500
        [settings] = [text for text in texts if text.startswith("## Your task")]
        assert settled in settings and "## Upstream node 1 columns" in settings
        if chat[-1] is _LONG_REPLIES[-1]:
            assert "TALK 0. " in texts[0] and all("TALK 11. " in text for text in texts)
            assert [ASK_WHEN_MISSING in text for text in texts] == [False] + [True] * (len(texts) - 1)


def test_a_follow_up_reads_the_whole_chat_in_its_first_call_and_its_later_calls_do_not_repeat_it(
    authed_client: TestClient, registered_flow: FlowGraph, monkeypatch: pytest.MonkeyPatch
) -> None:
    provider = ScriptedProvider(_staged_run())
    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: provider)
    monkeypatch.setattr(agent_routes_module, "_takes_one_call", lambda *_a, **_kw: False)
    chat = _long_chat()
    start = {"flow_id": 1, "prompt": "keep the EU rows", "surface": "agent_staged", "provider": "openai"}
    ids = {"session_id": "chat-once", "send_values": True, "history": chat, "verify_plan_completion": True}
    assert authed_client.post("/ai/agent/start", json={**start, **ids}).status_code == 200
    ran = len(provider.calls)

    since = [
        {"role": "user", "content": "keep the EU rows"},
        {"role": "assistant", "content": "I staged a change to the flow."},
        {"role": "user", "content": "Big is 100 or more."},
        {"role": "assistant", "content": "SINCE: " + "s" * 1_500},
        {"role": "user", "content": "What else is in here?"},
        {"role": "assistant", "content": "LAST: " + "s" * 1_500},
    ]
    provider.replies = [
        _tool("flowfile.meta.classify_intent", {"op_kind": "add", "rationale": "x"}, "p"),
        _tool("flowfile.meta.pick_node_type", {"node_type": "filter", "rationale": "x"}, "q"),
        *_staged_run()[1:4],
    ]
    body = {"action": "user_message", "message": "keep the big ones", "send_values": True, "history": [*chat, *since]}
    response = authed_client.post("/ai/agent/chat-once/followup", json=body)
    assert response.status_code == 200, response.text

    planned, *later = ("\n".join(m.content or "" for m in call if m.role == "user") for call in provider.calls[ran:])
    assert "REPLY 2: " in planned and "SINCE: " in planned and "Big is 100 or more." in planned
    assert len(later) >= 4
    said = (DEFINITION, "keep the EU rows", "Big is 100 or more.", "keep the big ones")
    for call in later:
        assert "LAST: " in call and len(call) < len(planned) - 20_000
        assert all(text in call for text in said)


def test_a_run_reads_a_wiring_order_and_a_column_name_in_the_persons_own_words_only(
    authed_client: TestClient, registered_flow: FlowGraph, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The chat before a request, in the app's words and an earlier reply's, once named a formula's column ``in``
    ("a turn marked as in another flow") and passed for an order to connect a new source."""
    history = [
        {"role": "user", "content": "What next?"},
        {"role": "assistant", "content": "You could connect the rates and join them.", "elsewhere": "Stock"},
    ]
    source = {"raw_data_format": {"columns": [{"name": "rate", "data_type": "Double"}], "data": [[1.5]]}}
    replies = [
        _tool("flowfile.meta.classify_intent", {"op_kind": "add", "rationale": "x"}, "a"),
        _tool("flowfile.meta.pick_node_type", {"node_type": "formula", "rationale": "x"}, "b"),
        _tool("flowfile.meta.pick_upstream", {"upstream_node_ids": [1], "rationale": "x"}, "c"),
        _tool("flowfile.graph.add_formula", {"function": "uppercase([region])"}, "d"),
        _tool("flowfile.meta.classify_intent", {"op_kind": "add", "rationale": "x"}, "e"),
        _tool("flowfile.meta.pick_node_type", {"node_type": "manual_input", "rationale": "x"}, "f"),
        _tool("flowfile.graph.add_manual_input", source, "g"),
        _tool("flowfile.meta.classify_intent", {"op_kind": "connect", "rationale": "wire it"}, "h"),
        _tool("flowfile.meta.classify_intent", {"op_kind": "other", "rationale": "Done."}, "i"),
    ]
    provider = ScriptedProvider(replies)
    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: provider)
    body = {"flow_id": 1, "prompt": "add the region in capitals, and a small rates table", "provider": "openai"}
    body |= {"surface": "agent_staged", "skip_plan": True, "session_id": "own-words", "history": history}
    response = authed_client.post("/ai/agent/start", json={**body, "send_values": True})
    assert response.status_code == 200, response.text

    staged = {e.tool_name: e.staged_node_payload["settings"] for e in sessions.get_session("own-words").staged_results}
    assert staged["flowfile.graph.add_formula"]["function"]["field"]["name"] == "derived"
    assert "flowfile.graph.add_manual_input" in staged
    assert "stage_advanced" in response.text and "single_stage_op" not in response.text


def test_a_follow_ups_own_column_name_wins_over_the_older_requests(
    authed_client: TestClient, registered_flow: FlowGraph, monkeypatch: pytest.MonkeyPatch
) -> None:
    def adds_a_formula(expression: str) -> list[Any]:
        return [
            _tool("flowfile.meta.classify_intent", {"op_kind": "add", "rationale": "x"}, "a"),
            _tool("flowfile.meta.pick_node_type", {"node_type": "formula", "rationale": "x"}, "b"),
            _tool("flowfile.meta.pick_upstream", {"upstream_node_ids": [1], "rationale": "x"}, "c"),
            _tool("flowfile.graph.add_formula", {"function": expression}, "d"),
            _tool("flowfile.meta.classify_intent", {"op_kind": "other", "rationale": "Done."}, "e"),
            "Done.",
        ]

    provider = ScriptedProvider(adds_a_formula("uppercase([region])"))
    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: provider)
    monkeypatch.setattr(agent_routes_module, "_takes_one_call", lambda *_a, **_kw: False)

    def name_of_the_formula() -> str:
        [staged] = sessions.get_session("latest-name").staged_results
        return staged.staged_node_payload["settings"]["function"]["field"]["name"]

    body = {"flow_id": 1, "prompt": "add the region in capitals as shout", "surface": "agent_staged"}
    body |= {"provider": "openai", "skip_plan": True, "session_id": "latest-name"}
    assert authed_client.post("/ai/agent/start", json=body).status_code == 200
    assert name_of_the_formula() == "shout"

    asked = [
        ("user_message", "add the region in small letters\nand save it as whisper", "whisper"),
        ("user_message", "do it again, same as before", "whisper"),
        ("rejected_diff", "save it as murmur", "murmur"),
        ("rejected_diff", "the result is not as expected", "whisper"),
        ("user_message", "call it gross instead", "gross"),
    ]
    for action, message, name in asked:
        provider.replies = adds_a_formula("lowercase([region])")
        sent = {"action": action, "message": message}
        response = authed_client.post("/ai/agent/latest-name/followup", json=sent)
        assert response.status_code == 200, response.text
        assert name_of_the_formula() == name


# Resume


def test_resume_discard_returns_json(
    authed_client: TestClient,
    registered_flow: FlowGraph,
    patch_provider: _FakeProvider,
) -> None:
    snap = sessions.capture_graph_snapshot(registered_flow)
    sess = sessions.AgentSession(
        flow_id=1,
        user_id=1,
        user_prompt="x",
        provider_name="anthropic",
        snapshot=snap,
        status="paused_drift",
    )
    sessions.register_session(sess)

    response = authed_client.post(
        f"/ai/agent/{sess.session_id}/resume",
        json={"action": "discard"},
    )
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "discarded"
    assert body["session_id"] == sess.session_id
    assert sessions.get_session(sess.session_id) is None


def test_resume_continue_streams(
    authed_client: TestClient,
    registered_flow: FlowGraph,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = _FakeProvider(tool_calls_per_step=[])
    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: fake)

    snap = sessions.capture_graph_snapshot(registered_flow)
    sess = sessions.AgentSession(
        flow_id=1,
        user_id=1,
        user_prompt="x",
        provider_name="anthropic",
        snapshot=snap,
        status="paused_drift",
    )
    sessions.register_session(sess)

    response = authed_client.post(
        f"/ai/agent/{sess.session_id}/resume",
        json={"action": "continue"},
    )
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    body = response.text
    assert "event: info" in body
    assert "event: complete" in body


def test_resume_409_not_paused(
    authed_client: TestClient,
    registered_flow: FlowGraph,
    patch_provider: _FakeProvider,
) -> None:
    snap = sessions.capture_graph_snapshot(registered_flow)
    sess = sessions.AgentSession(
        flow_id=1,
        user_id=1,
        user_prompt="x",
        provider_name="anthropic",
        snapshot=snap,
        status="running",
    )
    sessions.register_session(sess)
    response = authed_client.post(
        f"/ai/agent/{sess.session_id}/resume",
        json={"action": "discard"},
    )
    assert response.status_code == 409


def test_resume_404_unknown_session(authed_client: TestClient) -> None:
    response = authed_client.post(
        "/ai/agent/no-such-id/resume",
        json={"action": "discard"},
    )
    assert response.status_code == 404


def test_resume_404_cross_user(
    authed_client: TestClient,
    registered_flow: FlowGraph,
    patch_provider: _FakeProvider,
) -> None:
    # Session owned by user 2; the authed client is user 1.
    snap = sessions.capture_graph_snapshot(registered_flow)
    sess = sessions.AgentSession(
        flow_id=1,
        user_id=2,
        user_prompt="x",
        provider_name="anthropic",
        snapshot=snap,
        status="paused_drift",
    )
    sessions.register_session(sess)
    response = authed_client.post(
        f"/ai/agent/{sess.session_id}/resume",
        json={"action": "discard"},
    )
    assert response.status_code == 404


# Abort


def test_abort_idempotent_on_completed(authed_client: TestClient, registered_flow: FlowGraph) -> None:
    snap = sessions.capture_graph_snapshot(registered_flow)
    sess = sessions.AgentSession(
        flow_id=1,
        user_id=1,
        user_prompt="x",
        provider_name="anthropic",
        snapshot=snap,
        status="completed",
        diff_id="d-123",
    )
    sessions.register_session(sess)

    response = authed_client.post(f"/ai/agent/{sess.session_id}/abort")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "aborted"
    assert body["partial_diff_id"] == "d-123"
    # Status is preserved as completed (not flipped to aborted).
    assert sessions.get_session(sess.session_id).status == "completed"


def test_abort_404_unknown(authed_client: TestClient) -> None:
    response = authed_client.post("/ai/agent/no-such-id/abort")
    assert response.status_code == 404


def test_abort_flips_running_session(authed_client: TestClient, registered_flow: FlowGraph) -> None:
    snap = sessions.capture_graph_snapshot(registered_flow)
    sess = sessions.AgentSession(
        flow_id=1,
        user_id=1,
        user_prompt="x",
        provider_name="anthropic",
        snapshot=snap,
        status="running",
    )
    sessions.register_session(sess)
    response = authed_client.post(f"/ai/agent/{sess.session_id}/abort")
    assert response.status_code == 200
    assert sessions.get_session(sess.session_id).status == "aborted"


# Get state


def test_get_state_404_unknown(authed_client: TestClient) -> None:
    response = authed_client.get("/ai/agent/no-such-id")
    assert response.status_code == 404


def test_a_session_id_no_store_could_name_is_refused(authed_client: TestClient, tmp_path) -> None:
    from flowfile_core.ai.session_store import DiskSessionRepository

    bad = "not.a.session.id"
    responses = [
        authed_client.get(f"/ai/agent/{bad}"),
        authed_client.post(f"/ai/agent/{bad}/abort"),
        authed_client.post(f"/ai/agent/{bad}/resume", json={"action": "discard"}),
        authed_client.post(f"/ai/agent/{bad}/followup", json={"message": "more"}),
    ]
    for response in responses:
        assert response.status_code == 422, response.text
        assert ["path", "session_id"] in [error["loc"] for error in response.json()["detail"]]
    with pytest.raises(ValueError):
        DiskSessionRepository(tmp_path)._session_path(1, "../2/other")


def test_get_state_returns_snapshot(authed_client: TestClient, registered_flow: FlowGraph) -> None:
    snap = sessions.capture_graph_snapshot(registered_flow)
    sess = sessions.AgentSession(
        flow_id=1,
        user_id=1,
        user_prompt="x",
        provider_name="anthropic",
        snapshot=snap,
        status="running",
        step_count=2,
    )
    sessions.register_session(sess)
    response = authed_client.get(f"/ai/agent/{sess.session_id}")
    assert response.status_code == 200
    body = response.json()
    assert body["session_id"] == sess.session_id
    assert body["status"] == "running"
    assert body["step_count"] == 2
    assert body["staged_count"] == 0
    assert "messages" not in body
    assert "snapshot" not in body


# Feature flag


def test_503_when_feature_flag_off(
    authed_client: TestClient,
    registered_flow: FlowGraph,
    patch_provider: _FakeProvider,
) -> None:
    original = FEATURE_FLAG_AI.value
    FEATURE_FLAG_AI.set(False)
    try:
        r1 = authed_client.post(
            "/ai/agent/start",
            json={"flow_id": 1, "prompt": "x", "provider": "anthropic"},
        )
        assert r1.status_code == 503

        r2 = authed_client.post("/ai/agent/anything/abort")
        assert r2.status_code == 503

        r3 = authed_client.get("/ai/agent/anything")
        assert r3.status_code == 503

        r4 = authed_client.post("/ai/agent/anything/resume", json={"action": "discard"})
        assert r4.status_code == 503

        r5 = authed_client.post(
            "/ai/agent/anything/followup",
            json={"action": "user_message", "message": "x"},
        )
        assert r5.status_code == 503
    finally:
        FEATURE_FLAG_AI.set(original)


# Followup endpoint


def _completed_session(flow_id: int = 1, *, status: str = "completed") -> sessions.AgentSession:
    snap = sessions.GraphSnapshot(flow_id=flow_id, node_ids=(1,), node_types={1: "manual_input"})
    return sessions.AgentSession(
        flow_id=flow_id,
        user_id=1,
        user_prompt="prior",
        provider_name="anthropic",
        snapshot=snap,
        status=status,  # type: ignore[arg-type]
    )


def test_w49_followup_404_unknown_session(authed_client: TestClient) -> None:
    response = authed_client.post(
        "/ai/agent/no-such-id/followup",
        json={"action": "user_message", "message": "hi"},
    )
    assert response.status_code == 404


def test_w49_followup_409_when_session_running(
    authed_client: TestClient,
    registered_flow: FlowGraph,
    patch_provider: _FakeProvider,
) -> None:
    sess = _completed_session(status="running")
    sessions.register_session(sess)
    response = authed_client.post(
        f"/ai/agent/{sess.session_id}/followup",
        json={"action": "user_message", "message": "go"},
    )
    assert response.status_code == 409
    assert "followup-resumable" in response.json()["detail"]


@pytest.mark.parametrize("selection", [[2], []])
def test_followup_refreshes_the_selected_nodes_and_pinned_tables(
    authed_client: TestClient, registered_flow: FlowGraph, monkeypatch: pytest.MonkeyPatch, selection: list[int]
) -> None:
    fake = _FakeProvider(tool_calls_per_step=[])
    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: fake)
    sess = _completed_session(status="completed")
    sess.selected_node_ids = [1]
    sess.catalog_table_ids = [3]
    sessions.register_session(sess)
    response = authed_client.post(
        f"/ai/agent/{sess.session_id}/followup",
        json={"action": "user_message", "message": "use this", "selected_node_ids": selection, "table_ids": [7, 7, -1]},
    )
    assert response.status_code == 200
    updated = sessions.get_session(sess.session_id, user_id=1)
    assert updated.selected_node_ids == selection
    assert updated.catalog_table_ids == [7]


@pytest.mark.parametrize("sent", [{}, {"table_ids": []}])
def test_a_followup_that_names_no_table_keeps_the_tables_the_run_started_from(
    authed_client: TestClient, registered_flow: FlowGraph, monkeypatch: pytest.MonkeyPatch, sent: dict
) -> None:
    fake = _FakeProvider(tool_calls_per_step=[])
    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: fake)
    sess = _completed_session(status="completed")
    sess.catalog_table_ids = [31]
    sessions.register_session(sess)
    response = authed_client.post(
        f"/ai/agent/{sess.session_id}/followup", json={"action": "user_message", "message": "try again", **sent}
    )
    assert response.status_code == 200
    assert sessions.get_session(sess.session_id, user_id=1).catalog_table_ids == [31]


def test_w49_followup_user_message_streams_sse(
    authed_client: TestClient,
    registered_flow: FlowGraph,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Mode 3 — completed-with-no-ops session + user_message → SSE re-entry."""
    fake = _FakeProvider(tool_calls_per_step=[])  # just emit a stop
    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: fake)

    sess = _completed_session(status="completed")
    sessions.register_session(sess)

    response = authed_client.post(
        f"/ai/agent/{sess.session_id}/followup",
        json={"action": "user_message", "message": "please continue"},
    )
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    body = response.text
    assert "event: info" in body
    assert "event: complete" in body or "event: awaiting_user_input" in body

    refreshed = sessions.get_session(sess.session_id, user_id=1)
    assert refreshed is not None
    user_msgs = [m for m in refreshed.messages if m.role == "user"]
    assert any("please continue" in (m.content or "") for m in user_msgs)


def test_w49_followup_rejected_diff_injects_synthetic_user_turn(
    authed_client: TestClient,
    registered_flow: FlowGraph,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Mode 1 — rejected diff with a user note → synthetic ``user`` turn
    in the conversation carrying the note + diff_id reference."""
    fake = _FakeProvider(tool_calls_per_step=[])
    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: fake)

    sess = _completed_session()
    sess.diff_id = "diff-rejected"
    sessions.register_session(sess)

    response = authed_client.post(
        f"/ai/agent/{sess.session_id}/followup",
        json={
            "action": "rejected_diff",
            "message": "please use the read node directly",
            "rejected_diff_id": "diff-rejected",
        },
    )
    assert response.status_code == 200

    refreshed = sessions.get_session(sess.session_id, user_id=1)
    assert refreshed is not None
    user_msgs = [m for m in refreshed.messages if m.role == "user"]
    rejection_msgs = [m for m in user_msgs if "rejected" in (m.content or "").lower()]
    assert rejection_msgs, "expected a synthetic rejection user message"
    content = rejection_msgs[-1].content
    assert "please use the read node directly" in content
    assert "diff-rejected" in content


def test_w49_followup_rejected_diff_generic_fallback_when_no_note(
    authed_client: TestClient,
    registered_flow: FlowGraph,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Acceptance test 2 — empty rejection note → generic fallback text."""
    fake = _FakeProvider(tool_calls_per_step=[])
    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: fake)

    sess = _completed_session()
    sess.diff_id = "diff-rejected"
    sessions.register_session(sess)

    response = authed_client.post(
        f"/ai/agent/{sess.session_id}/followup",
        json={"action": "rejected_diff", "rejected_diff_id": "diff-rejected"},
    )
    assert response.status_code == 200

    refreshed = sessions.get_session(sess.session_id, user_id=1)
    assert refreshed is not None
    rejection_msgs = [m for m in refreshed.messages if m.role == "user" and "rejected" in (m.content or "").lower()]
    assert rejection_msgs
    assert "no specific reason" in rejection_msgs[-1].content.lower()


def test_w49_followup_user_message_empty_returns_422(
    authed_client: TestClient,
    registered_flow: FlowGraph,
    patch_provider: _FakeProvider,
) -> None:
    """``user_message`` action with whitespace-only message → 422."""
    sess = _completed_session()
    sessions.register_session(sess)
    response = authed_client.post(
        f"/ai/agent/{sess.session_id}/followup",
        json={"action": "user_message", "message": "   "},
    )
    assert response.status_code == 422


def test_w49_followup_404_cross_user(
    authed_client: TestClient,
    registered_flow: FlowGraph,
    patch_provider: _FakeProvider,
) -> None:
    """Session owned by user 2 → user 1's followup returns 404 (no leak)."""
    snap = sessions.capture_graph_snapshot(registered_flow)
    sess = sessions.AgentSession(
        flow_id=1,
        user_id=2,
        user_prompt="x",
        provider_name="anthropic",
        snapshot=snap,
        status="completed",
    )
    sessions.register_session(sess)
    response = authed_client.post(
        f"/ai/agent/{sess.session_id}/followup",
        json={"action": "user_message", "message": "hi"},
    )
    assert response.status_code == 404


def test_w49_followup_accepts_awaiting_user_input(
    authed_client: TestClient,
    registered_flow: FlowGraph,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Mode 2 — session in ``awaiting_user_input`` accepts followup."""
    fake = _FakeProvider(tool_calls_per_step=[])
    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: fake)

    sess = _completed_session(status="awaiting_user_input")
    sessions.register_session(sess)

    response = authed_client.post(
        f"/ai/agent/{sess.session_id}/followup",
        json={"action": "user_message", "message": "filter on region"},
    )
    assert response.status_code == 200


def _session_that_held_values(flow: FlowGraph, provider_name: str) -> sessions.AgentSession:
    sess = sessions.AgentSession(
        session_id="model-change",
        flow_id=1,
        user_id=1,
        user_prompt="sort it",
        surface="agent_complex",
        provider_name=provider_name,
        send_values=True,
        snapshot=sessions.capture_graph_snapshot(flow),
        status="completed",
    )
    sess.messages = _build_initial_messages(flow, sess)
    return sess


@pytest.mark.parametrize(("next_model", "starts_over"), [("anthropic", True), (LOCAL_PROVIDER_ID, False)])
def test_a_session_that_held_values_starts_over_when_the_model_changes_from_on_device_to_cloud(
    next_model: str, starts_over: bool
) -> None:
    flow = FlowGraph(flow_settings=_flow_settings(), name="model_change")
    flow.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=1,
            node_id=1,
            raw_data_format=input_schema.RawData(
                columns=[input_schema.MinimalFieldInfo(name="name", data_type="String")], data=[["ROWCANARY-71"]]
            ),
        )
    )
    sess = _session_that_held_values(flow, LOCAL_PROVIDER_ID)
    assert "ROWCANARY-71" in sess.messages[1].content
    model = ScriptedProvider()
    model.name = next_model
    with get_db_context() as db:
        asyncio.run(agent_routes_module._take_data_rule(db, sess, flow, False, model))
    assert sess.send_values is (not starts_over)
    assert ("ROWCANARY-71" not in sess.messages[1].content) is starts_over


def test_switching_send_values_on_mid_session_updates_samples_mode_and_context(monkeypatch) -> None:
    """Enabling send_values on a follow-up updates samples_mode so context rows flow immediately."""
    monkeypatch.setenv("FLOWFILE_AI_SEND_DATA", "true")
    flow = FlowGraph(flow_settings=_flow_settings(), name="toggle_values_on")
    flow.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=1,
            node_id=1,
            raw_data_format=input_schema.RawData(
                columns=[input_schema.MinimalFieldInfo(name="Date", data_type="String")],
                data=[["11/20/2015"]],
            ),
        )
    )
    flow.run_graph()

    sess = sessions.AgentSession(
        session_id="toggle-on",
        flow_id=1,
        user_id=1,
        user_prompt="convert Date",
        surface="agent_complex",
        provider_name="openai",
        samples_mode="off",
        send_values=False,
        snapshot=sessions.capture_graph_snapshot(flow),
        status="completed",
    )
    sess.messages = _build_initial_messages(flow, sess)
    assert "11/20/2015" not in sess.messages[1].content

    model = ScriptedProvider()
    model.name = "openai"
    with get_db_context() as db:
        asyncio.run(agent_routes_module._take_data_rule(db, sess, flow, True, model))

    assert sess.send_values is True
    assert sess.samples_mode == "regex"
    assert "11/20/2015" in sess.messages[1].content

    with get_db_context() as db:
        asyncio.run(agent_routes_module._take_data_rule(db, sess, flow, False, model))

    assert sess.send_values is False
    assert sess.samples_mode == "off"
    assert "11/20/2015" not in sess.messages[1].content


_CHAT_PROMPT = (
    "The user previously had this chat conversation in the AI drawer:\n\n"
    "User: what could I join the orders with?\n\n"
    "Assistant: You could read /Users/someone/private/payroll.csv and join it.\n\n"
    "---\n\nUser's latest message: yes, do that\n\nUse the conversation above as the context for what to build."
)


def _read_call(path: str) -> dict[str, Any]:
    received = input_schema.ReceivedTable.create_from_path(path)
    return input_schema.NodeRead(flow_id=1, node_id=9, received_file=received).model_dump(mode="json")


def test_live_takes_only_the_persons_own_words_and_their_typed_follow_up(
    authed_client: TestClient, registered_flow: FlowGraph, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from flowfile_core.ai import node_policy
    from flowfile_core.ai.agents.planner.loop import inject_followup_message
    from flowfile_core.ai.tools import InsertionContext

    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: _FakeProvider())
    response = authed_client.post(
        "/ai/agent/start",
        json={"flow_id": 1, "prompt": _CHAT_PROMPT, "surface": "agent_live", "session_id": "live-words"},
    )
    assert response.status_code == 200
    response.text  # noqa: B018
    session = sessions.get_session("live-words", user_id=1)
    assert session.person_words() == "yes, do that"

    add_read, ctx = "flowfile.graph.add_read", InsertionContext()
    payroll = _read_call("/Users/someone/private/payroll.csv")
    assert node_policy.live_choice(registered_flow, add_read, payroll, ctx, words=session.person_words()) == "stage"

    # Absolute on every OS, so the resolved path the read carries is the one typed.
    later = str(tmp_path / "later.csv")
    inject_followup_message(session, action="user_message", message=f"now read {later} too")
    assert node_policy.live_choice(registered_flow, add_read, _read_call(later), ctx, words=session.person_words()) == (
        "apply"
    )


def test_a_column_kept_back_mid_session_starts_the_session_over(monkeypatch: pytest.MonkeyPatch) -> None:
    from flowfile_core.ai.agents.planner.loop import inject_followup_message

    flow = _flow_with_orders()
    sess = _session_that_held_values(flow, "openai")
    call = ToolCall(id="t1", name="flowfile.schema.read_node_preview", arguments={"node_id": 1})
    sess.messages += [
        Message(role="assistant", content=None, tool_calls=[call]),
        Message(role="tool", tool_call_id="t1", name=call.name, content="rows: region=EU-CANARY-7"),
    ]
    monkeypatch.setattr(agent_routes_module, "kept_columns", lambda _db, _flow, _user_id: {"region"})
    added = inject_followup_message(sess, action="user_message", message="now filter it")
    model = ScriptedProvider()
    model.name = "openai"

    with get_db_context() as db:
        asyncio.run(agent_routes_module._take_data_rule(db, sess, flow, True, model, added))

    assert sess.kept_columns == ["region"]
    assert not any("EU-CANARY-7" in str(m.content) for m in sess.messages)
    assert sess.messages[-1] is added and len(sess.messages) == 3


def test_the_staged_agent_is_told_which_steps_are_selected() -> None:
    flow = _flow_with_orders()
    sess = sessions.AgentSession(
        flow_id=1,
        user_id=1,
        user_prompt="change this step",
        provider_name="openai",
        snapshot=sessions.capture_graph_snapshot(flow),
        selected_node_ids=[1],
    )
    picked = _build_initial_messages(flow, sess)[1].content
    sess.selected_node_ids = []
    plain = _build_initial_messages(flow, sess)[1].content

    assert "## Selected on the canvas" in picked and "node 1 (manual_input)" in picked
    assert "Selected on the canvas" not in plain
    assert plain.split("## Goal")[0] in picked


@pytest.mark.parametrize(
    ("steps", "files", "kept"),
    [
        (None, {}, []),
        ((), {"/data/a.csv": None}, []),
        (("union",), {}, ["union"]),
        (("union",), {"/data/a.csv": None}, ["union", "read"]),
    ],
)
def test_a_run_that_falls_back_keeps_the_steps_the_model_named(monkeypatch, steps, files, kept) -> None:
    from flowfile_core.ai.agents import one_call

    async def refuse(**_kw: Any) -> AsyncIterator[Any]:
        fallback = one_call.FallBack(one_call.OTHER_STEPS)
        if steps is not None:
            fallback.steps = steps
        raise fallback
        yield

    prepared = one_call.Prepared(fingerprint="", imports="")
    prepared.files = files
    monkeypatch.setattr(one_call, "prepare", lambda *_a: prepared)
    monkeypatch.setattr(one_call, "run", refuse)
    monkeypatch.setattr(agent_routes_module, "_takes_one_call", lambda *_a: True)

    async def planner(**_kw: Any) -> AsyncIterator[Any]:
        return
        yield

    monkeypatch.setattr(agent_routes_module, "run_planner_session", planner)
    flow = _flow_with_orders()
    session = sessions.AgentSession(
        flow_id=1, user_id=1, user_prompt="x", provider_name="x", snapshot=sessions.capture_graph_snapshot(flow)
    )

    async def drain() -> None:
        async for _ in agent_routes_module._agent_events(
            session=session,
            flow=flow,
            provider=_FakeProvider(),
            max_tokens=1,
            max_retries_per_step=1,
            usage={"calls": 1},
            run=agent_routes_module._Run(),
        ):
            pass

    asyncio.run(drain())
    assert session.surface == "agent_complex" and session.needed_steps == kept


@pytest.mark.parametrize(
    ("body", "kept"),
    [
        ({"action": "user_message", "message": "now pivot it"}, []),
        ({"action": "rejected_diff", "message": "wrong order"}, ["union"]),
    ],
)
def test_a_new_message_may_need_any_step_and_a_rejection_keeps_the_named_ones(
    authed_client, registered_flow, patch_provider, body, kept
) -> None:
    session = sessions.AgentSession(
        session_id="named-steps",
        flow_id=1,
        user_id=1,
        user_prompt="stack them",
        surface="agent_complex",
        path="staged",
        needed_steps=["union"],
        provider_name="anthropic",
        snapshot=sessions.capture_graph_snapshot(registered_flow),
        messages=[Message(role="system", content="s"), Message(role="user", content="u")],
        status="completed",
    )
    sessions.register_session(session)

    assert authed_client.post("/ai/agent/named-steps/followup", json=body).status_code == 200
    assert sessions.get_session("named-steps").needed_steps == kept


@pytest.mark.parametrize("send_values", [True, False])
def test_the_record_of_a_run_on_an_empty_canvas_counts_the_rows_of_a_file_it_previewed(
    authed_client: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, send_values: bool
) -> None:
    path = tmp_path / "orders.csv"
    path.write_text("region,amount\nROWCANARY-72,3\nEast,4\n")
    flow_file_handler._flows[1] = FlowGraph(flow_settings=_flow_settings(), name="empty")
    flow_file_handler._register_user_session(1, 1)
    provider = _RecordingProvider()
    provider._steps = [
        [ToolCall(id="t1", name="flowfile.graph.add_read", arguments=_read_call(str(path)))],
        [ToolCall(id="t2", name="flowfile.schema.read_node_preview", arguments={"node_id": 9})],
    ]
    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: provider)
    asked = {"flow_id": 1, "prompt": "read the file", "surface": "agent_complex", "provider": "anthropic"}
    try:
        response = authed_client.post("/ai/agent/start", json={**asked, "send_values": send_values})
    finally:
        flow_file_handler._flows.pop(1, None)
    closing = json.loads(response.text.split("event: complete\n", 1)[1].split("data: ", 1)[1].split("\n", 1)[0])
    assert any("ROWCANARY-72" in text for text in provider.seen) is send_values
    assert any("predicted columns: region, amount" in text for text in provider.seen)
    sent = closing["sent"]
    assert sent["level"] == ("values" if send_values else "structure")
    [read] = sent["sources"]
    rows = 2 if send_values else 0
    assert (read["name"], read["kind"], read["columns"], read["rows_sampled"]) == ("orders.csv", "file", 2, rows)


def test_a_run_on_an_empty_canvas_that_stages_no_source_still_records_that_nothing_went(
    authed_client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    flow_file_handler._flows[1] = FlowGraph(flow_settings=_flow_settings(), name="empty")
    flow_file_handler._register_user_session(1, 1)
    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: _RecordingProvider())
    asked = {"flow_id": 1, "prompt": "what can you do", "surface": "agent_complex", "provider": "anthropic"}
    try:
        response = authed_client.post("/ai/agent/start", json={**asked, "send_values": False})
    finally:
        flow_file_handler._flows.pop(1, None)
    closing = json.loads(response.text.split("event: complete\n", 1)[1].split("data: ", 1)[1].split("\n", 1)[0])
    assert (closing["sent"]["level"], closing["sent"]["sources"]) == ("nothing", [])


def test_a_followup_without_the_switch_counts_no_row_the_run_before_it_was_shown(
    authed_client: TestClient, registered_flow: FlowGraph, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The session starts over when values go off, so the rows an earlier run previewed are not in its prompt."""
    path = tmp_path / "orders.csv"
    path.write_text("region,amount\nROWCANARY-73,3\nEast,4\n")
    provider = _RecordingProvider()
    provider._steps = [
        [ToolCall(id="t1", name="flowfile.graph.add_read", arguments=_read_call(str(path)))],
        [ToolCall(id="t2", name="flowfile.schema.read_node_preview", arguments={"node_id": 9})],
    ]
    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: provider)
    asked = {"flow_id": 1, "prompt": "read the file", "surface": "agent_complex", "provider": "anthropic"}

    def sent(response: Any) -> dict[str, Any]:
        data = response.text.split("event: complete\n", 1)[1].split("data: ", 1)[1].split("\n", 1)[0]
        return json.loads(data)["sent"]

    first = sent(authed_client.post("/ai/agent/start", json={**asked, "send_values": True, "session_id": "rows-off"}))
    assert (first["level"], [s["rows_sampled"] for s in first["sources"]]) == ("values", [0, 2])
    assert (first["sources"][1]["name"], first["sources"][1]["columns"]) == ("orders.csv", 2)
    before = len(provider.seen)
    again = {"action": "user_message", "message": "and sort it", "send_values": False}
    later = sent(authed_client.post("/ai/agent/rows-off/followup", json=again))
    assert not [text for text in provider.seen[before:] if "ROWCANARY-73" in text]
    assert (later["level"], later["sources"][0]["rows_sampled"]) == ("structure", 0)
    on_again = {"action": "user_message", "message": "and show it", "send_values": True}
    last = sent(authed_client.post("/ai/agent/rows-off/followup", json=on_again))
    assert not [text for text in provider.seen[before:] if "ROWCANARY-73" in text]
    assert (last["level"], last["sources"][0]["rows_sampled"]) == ("values", 0), "those rows left the prompt"


@pytest.mark.parametrize("send_values", [True, False])
def test_the_reply_on_a_changed_step_does_not_tell_the_steps_own_description(
    authed_client: TestClient, registered_flow: FlowGraph, monkeypatch: pytest.MonkeyPatch, send_values: bool
) -> None:
    """The prompt shows it only where values may go, so the echo of a change that left it alone never does."""
    settings = input_schema.NodeFilter(
        flow_id=1, node_id=2, depending_on_id=1, description="only DESCCANARY-3", **_filter_args()
    )
    registered_flow.add_filter(settings)
    add_connection(registered_flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
    changed = {"filter_input": {"filter_type": "advanced", "mode": "advanced", "advanced_filter": "[region]=='US'"}}
    arguments = {"node_id": 2, "node_type": "filter", "settings": {"depending_on_id": 1, **changed}}
    provider = _RecordingProvider()
    provider._steps = [[ToolCall(id="t1", name="flowfile.graph.update_node_settings", arguments=arguments)]]
    monkeypatch.setattr(agent_routes_module, "resolve", lambda *_a, **_kw: provider)
    asked = {"flow_id": 1, "prompt": "keep the US", "surface": "agent_complex", "provider": "anthropic"}
    response = authed_client.post("/ai/agent/start", json={**asked, "send_values": send_values})
    closing = json.loads(response.text.split("event: complete\n", 1)[1].split("data: ", 1)[1].split("\n", 1)[0])
    [reply] = [text for text in provider.seen if text.startswith("status: staged")]
    assert "[region]=='US'" in reply and "DESCCANARY-3" not in reply
    assert any("DESCCANARY-3" in text for text in provider.seen) is send_values
    [change] = closing["diff_payload"]["modifications"]
    assert change["new_settings"]["description"] == "only DESCCANARY-3", "the step keeps its description"
