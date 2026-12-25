"""A column the semantic model keeps back from AI is named in no prompt of the agent and the canvas builders."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient

from flowfile_core import flow_file_handler, main
from flowfile_core.ai import (
    agent_routes,
    autocomplete_routes,
    command_palette_routes,
    generate_routes,
    node_codegen_routes,
    sessions,
    suggest_next_node_routes,
)
from flowfile_core.ai.agents import one_call
from flowfile_core.ai.agents.planner.messages import _build_fill_settings_user_message
from flowfile_core.ai.providers.base import ChatResponse, ToolCall, Usage
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.auth.models import User as PydanticUser
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
from flowfile_core.notebook.runner import install_notebook_runner
from flowfile_core.schemas import input_schema, schemas, transform_schema
from tests.semantic.world import build_world, drop_world, say

_FLOW_ID = 9841


class _Recording:
    """Keeps every message it is sent; answers with ``tool_calls`` once, then with a JSON answer."""

    name = "openai"
    model = "gpt-test"
    supports_tools = True
    supports_streaming = False

    def __init__(self, tool_calls: list[ToolCall] | None = None) -> None:
        self.tool_calls = list(tool_calls or [])
        self.seen: list[str] = []

    async def chat(self, messages: Any, **_kw: Any) -> ChatResponse:
        self.seen.extend(str(m.content or "") for m in messages)
        calls, self.tool_calls = self.tool_calls, []
        return ChatResponse(
            model=self.model,
            content=None if calls else '{"answer": "ok"}',
            tool_calls=calls,
            finish_reason="tool_calls" if calls else "stop",
            usage=Usage(),
        )


@pytest.fixture
def client() -> Iterator[TestClient]:
    install_notebook_runner()
    main.app.dependency_overrides[get_current_active_user] = lambda: PydanticUser(id=1, username="local_user")
    try:
        yield TestClient(main.app)
    finally:
        main.app.dependency_overrides.pop(get_current_active_user, None)
        sessions.clear_for_tests()


def _reader_flow(table_id: int) -> FlowGraph:
    settings = schemas.FlowSettings(flow_id=_FLOW_ID, execution_mode="Performance", execution_location="local")
    flow = FlowGraph(flow_settings=settings, name="kept_back")
    flow.add_catalog_reader(input_schema.NodeCatalogReader(flow_id=_FLOW_ID, node_id=1, catalog_table_id=table_id))
    flow.add_polars_code(
        input_schema.NodePolarsCode(
            flow_id=_FLOW_ID,
            node_id=2,
            depending_on_ids=[1],
            polars_code_input=transform_schema.PolarsCodeInput(polars_code="output_df = input_df"),
        )
    )
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
    flow_file_handler._flows[_FLOW_ID] = flow
    flow_file_handler._register_user_session(1, _FLOW_ID)
    return flow


def test_a_restricted_column_is_named_in_no_prompt_of_the_agent_or_the_builders(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    world = build_world(owner_id=1)
    seen: list[str] = []
    try:
        say(world.field("orders", "card_number"), "confidentiality", "restricted")
        flow = _reader_flow(world.orders_id)

        def post(module: Any, path: str, body: dict[str, Any], provider: _Recording | None = None) -> None:
            provider = provider or _Recording()
            monkeypatch.setattr(module, "resolve", lambda *_a, **_k: provider)
            response = client.post(path, json={"flow_id": _FLOW_ID, "provider": "openai", **body})
            assert response.status_code == 200, (path, response.text)
            assert provider.seen, path
            seen.extend(provider.seen)

        schema_call = ToolCall(id="t1", name="flowfile.schema.read_node_schema", arguments={"node_id": 1})
        post(
            agent_routes,
            "/ai/agent/start",
            {"prompt": "keep the west", "surface": "agent_complex", "send_values": True, "session_id": "kept-agent"},
            _Recording([schema_call]),
        )
        post(command_palette_routes, "/ai/command_palette", {"prompt": "sort it", "send_values": True})
        post(node_codegen_routes, "/ai/generate_node_code", {"node_id": 2, "prompt": "keep the west"})
        post(generate_routes, "/ai/generate", {"user_request": "sort it", "mode": "code", "send_values": True})
        post(suggest_next_node_routes, "/ai/suggest_next_node", {"upstream_node_id": 1})
        post(autocomplete_routes, "/ai/autocomplete/join_keys", {"left_node_id": 1, "right_node_id": 1})

        session = sessions.get_session("kept-agent")
        assert session.kept_columns == ["card_number"]
        session.picked_upstream_ids = [1]
        seen.append(_build_fill_settings_user_message(session, flow) or "")
        with pytest.raises(one_call.FallBack) as fell_back:
            one_call.prepare(flow, session)
        assert fell_back.value.reason == one_call.KEPT_BACK
    finally:
        flow_file_handler._flows.pop(_FLOW_ID, None)
        drop_world(world)
    assert any("region" in text for text in seen)
    assert not [text for text in seen if "card_number" in text]


def test_an_earlier_reply_naming_a_kept_column_of_a_table_the_run_was_given_goes_to_no_model() -> None:
    import asyncio
    from types import SimpleNamespace

    from flowfile_core.database.connection import get_db_context

    world = build_world(owner_id=1)
    try:
        say(world.field("orders", "card_number"), "confidentiality", "restricted")
        session = SimpleNamespace(
            user_id=1, catalog_table_ids=[world.orders_id], catalog_offered=[], send_values=True, chat_values=False
        )
        turns = [
            SimpleNamespace(role="assistant", content="card_number is text.", values=False),
            SimpleNamespace(role="assistant", content="region is text.", values=False),
        ]
        with get_db_context() as db:
            chat = asyncio.run(agent_routes._chat_for(db, session, SimpleNamespace(nodes=[]), turns))
    finally:
        drop_world(world)
    assert [turn.content for turn in chat] == ["region is text."]
