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
from flowfile_core.ai.providers import LOCAL_PROVIDER_ID
from flowfile_core.ai.providers.base import ChatResponse, Message, ToolCall, Usage
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.auth.models import User as PydanticUser
from flowfile_core.configs.settings import FEATURE_FLAG_AI
from flowfile_core.database.connection import get_db_context
from flowfile_core.flowfile.flow_graph import FlowGraph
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
