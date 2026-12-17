"""Single-shot full sends the node tools and the graph tools only, each node tool's settings without the fields the
planner fills, and the executor still fills them when it stages a step."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from flowfile_core.ai import diff as diff_module
from flowfile_core.ai import sessions
from flowfile_core.ai.agents.planner import run_planner_session
from flowfile_core.ai.context.builder import assemble_system_prompt
from flowfile_core.ai.providers.base import ChatResponse, ToolCall, Usage
from flowfile_core.ai.tools.meta_ops import META_OPS_TOOLS
from flowfile_core.ai.tools.registry import _PLANNER_INJECTED_SETTINGS_FIELDS, build_tool_catalog
from flowfile_core.flowfile.flow_graph import FlowGraph
from flowfile_core.schemas import input_schema, schemas

_FLOW_ID = 9851
_STEP_TOOLS = {tool.name for tool in META_OPS_TOOLS}


class _Scripted:
    name = "fake"
    model = "fake-default"
    supports_tools = True
    supports_streaming = False

    def __init__(self, replies: list[Any]) -> None:
        self.replies = list(replies)
        self.tools: list[list[Any]] = []

    async def chat(self, messages, tools=None, **_kw) -> ChatResponse:  # type: ignore[no-untyped-def]
        self.tools.append(list(tools or []))
        reply = self.replies.pop(0)
        calls = reply if isinstance(reply, list) else []
        return ChatResponse(
            model=self.model,
            content=None if calls else reply,
            tool_calls=calls,
            finish_reason="tool_calls" if calls else "stop",
            usage=Usage(),
        )


def _flow() -> FlowGraph:
    settings = schemas.FlowSettings(
        flow_id=_FLOW_ID, execution_mode="Performance", execution_location="local", path="/tmp/test_single_shot_full"
    )
    flow = FlowGraph(flow_settings=settings, name="single_shot_full")
    flow.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=_FLOW_ID,
            node_id=1,
            pos_x=40,
            pos_y=120,
            raw_data_format=input_schema.RawData(
                columns=[
                    input_schema.MinimalFieldInfo(name="currency", data_type="String"),
                    input_schema.MinimalFieldInfo(name="rate", data_type="Double"),
                ],
                data=[["USD", "EUR", "USD"], [1.09, 1.0, 1.1]],
            ),
        )
    )
    flow.get_node(1).get_predicted_schema()
    return flow


def _titles(node: Any) -> list[str]:
    if isinstance(node, dict):
        own = [node["title"]] if isinstance(node.get("title"), str) else []
        return own + [t for key, value in node.items() if key not in ("default", "enum") for t in _titles(value)]
    if isinstance(node, list):
        return [t for item in node for t in _titles(item)]
    return []


def test_single_shot_full_offers_no_step_of_the_staged_loop_in_its_tools_or_its_catalog() -> None:
    names = {tool.name for tool in build_tool_catalog(surface="agent_complex")}

    assert names.isdisjoint(_STEP_TOOLS)
    assert "flowfile.graph.add_unique" in names and "flowfile.graph.update_node_settings" in names
    prompt = assemble_system_prompt("agent_complex")
    assert not [name for name in _STEP_TOOLS if name in prompt]
    assert "### flowfile.graph.add_unique" in prompt


def test_single_shot_full_sends_each_node_tool_without_the_fields_the_planner_fills() -> None:
    hidden = _PLANNER_INJECTED_SETTINGS_FIELDS - {"depending_on_id", "depending_on_ids"}
    tools = [t for t in build_tool_catalog(surface="agent_complex") if t.name.startswith("flowfile.graph.add_")]

    for tool in tools:
        properties = tool.parameters.get("properties") or {}
        assert hidden.isdisjoint(properties), (tool.name, sorted(hidden & set(properties)))
        assert hidden.isdisjoint(tool.parameters.get("required") or []), tool.name
        assert "$schema" not in tool.parameters, tool.name
        assert not _titles(tool.parameters), tool.name
    unique = next(t for t in tools if t.name == "flowfile.graph.add_unique").parameters["properties"]
    assert "depending_on_id" in unique and "unique_input" in unique
    full = next(t for t in build_tool_catalog() if t.name == "flowfile.graph.add_unique")
    assert {"flow_id", "node_id", "output_field_config"} <= set(full.parameters["properties"])


def test_a_step_staged_through_single_shot_full_gets_every_field_the_planner_fills() -> None:
    sessions.clear_for_tests()
    diff_module.clear_for_tests()
    flow = _flow()
    session = sessions.AgentSession(
        flow_id=_FLOW_ID,
        user_id=7,
        user_prompt="keep one row per currency",
        surface="agent_complex",
        provider_name="fake",
        snapshot=sessions.capture_graph_snapshot(flow),
        send_values=True,
        max_steps=4,
    )
    add_unique = ToolCall(
        id="u",
        name="flowfile.graph.add_unique",
        arguments={"depending_on_id": 1, "unique_input": {"columns": ["currency"], "strategy": "any"}},
    )
    provider = _Scripted([[add_unique], "Staged one row per currency."])

    async def drain() -> list[Any]:
        return [e async for e in run_planner_session(session=session, flow=flow, provider=provider)]

    try:
        events = asyncio.run(drain())
    finally:
        sessions.clear_for_tests()

    assert all(name not in _STEP_TOOLS for tools in provider.tools for name in (t.name for t in tools))
    [complete] = [e for e in events if e.event == "complete"]
    [addition] = complete.payload["diff_payload"]["additions"]
    settings = addition["settings"]
    assert addition["node_type"] == "unique"
    assert settings["flow_id"] == _FLOW_ID and settings["user_id"] == 7
    assert settings["node_id"] == 2 and settings["depending_on_id"] == 1
    assert settings["pos_x"] > 40 and settings["pos_y"] is not None
    assert settings["unique_input"]["columns"] == ["currency"]
    assert addition["insertion_context"]["upstream_node_ids"] == [1]
    assert flow.get_node(2) is None


def _join_call(cid: str, **wiring: Any) -> ToolCall:
    return ToolCall(
        id=cid,
        name="flowfile.graph.add_join",
        arguments={
            **wiring,
            "join_input": {
                "join_mapping": [{"left_col": "currency", "right_col": "currency"}],
                "left_select": {"renames": [{"old_name": "currency"}, {"old_name": "rate"}]},
                "right_select": {"renames": [{"old_name": "currency"}, {"old_name": "country"}]},
                "how": "inner",
            },
        },
    )


def _countries(cid: str) -> ToolCall:
    return ToolCall(
        id=cid,
        name="flowfile.graph.add_manual_input",
        arguments={
            "raw_data_format": {
                "columns": [{"name": "currency", "data_type": "String"}, {"name": "country", "data_type": "String"}],
                "data": [["USD", "EUR"], ["US", "DE"]],
            }
        },
    )


@pytest.mark.parametrize(
    "wiring", [{"depending_on_ids": [1, 2]}, {"depending_on_ids": [1], "right_input_node_id": 2}], ids=["both", "left"]
)
def test_a_join_wired_through_its_settings_on_single_shot_full_stages_with_both_inputs(wiring) -> None:
    sessions.clear_for_tests()
    diff_module.clear_for_tests()
    flow = _flow()
    session = sessions.AgentSession(
        flow_id=_FLOW_ID,
        user_id=7,
        user_prompt="add the countries and join them on currency",
        surface="agent_complex",
        provider_name="fake",
        snapshot=sessions.capture_graph_snapshot(flow),
        send_values=True,
        max_steps=6,
    )
    provider = _Scripted([[_countries("m")], [_join_call("j", **wiring)], "Joined the countries."])

    async def drain() -> list[Any]:
        return [e async for e in run_planner_session(session=session, flow=flow, provider=provider)]

    try:
        events = asyncio.run(drain())
    finally:
        sessions.clear_for_tests()

    assert not [e for e in events if e.event == "tool_call_rejected"], [e.payload for e in events]
    [complete] = [e for e in events if e.event == "complete"]
    join = next(a for a in complete.payload["diff_payload"]["additions"] if a["node_type"] == "join")
    assert join["insertion_context"]["upstream_node_ids"] == [1]
    assert join["insertion_context"]["right_input_node_id"] == 2
