"""A run is offered the tools its flow has something for: source steps on a flow with no step, everything once a
source is staged, and on a run that only adds steps no change to a step that was there. The system prompt describes
the tools offered and no other, and a call a model makes anyway is refused before it is dispatched."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from flowfile_core.ai import diff as diff_module
from flowfile_core.ai import sessions
from flowfile_core.ai.agents.planner import flow_state, run_planner_session, turn_tools
from flowfile_core.ai.agents.planner.loop import _follow_plan_step
from flowfile_core.ai.agents.planner.messages import _build_initial_messages
from flowfile_core.ai.context.builder import assemble_system_prompt, catalog_table_rules
from flowfile_core.ai.providers.base import ChatResponse, ToolCall, Usage
from flowfile_core.ai.tools import availability
from flowfile_core.ai.tools.availability import FlowState
from flowfile_core.ai.tools.meta_ops import (
    CLASSIFY_INTENT_TOOL_NAME,
    OP_KIND_NAMES,
    PICK_NODE_TYPE_TOOL_NAME,
    PICKABLE_NODE_TYPES,
)
from flowfile_core.ai.tools.registry import build_tool_catalog
from flowfile_core.ai.tools.step_menu import DESCRIBE_STEP, PLACE_STEP
from flowfile_core.configs.node_store.nodes import get_source_node_types
from flowfile_core.flowfile.flow_graph import FlowGraph
from flowfile_core.schemas import input_schema, schemas

_FLOW_ID = 9871
_SOURCE_TOOLS = {f"flowfile.graph.add_{node_type}" for node_type in get_source_node_types()}
_CHANGING = {
    "flowfile.graph.update_node_settings",
    "flowfile.graph.delete_node",
    "flowfile.graph.delete_connection",
    "flowfile.graph.connect",
}
_READING = {"flowfile.schema.read_node_schema", "flowfile.schema.read_node_preview"}
_EMPTY = FlowState(live=0)


class _Scripted:
    """A tool-calling provider with scripted replies; it keeps each call's tools and messages."""

    name = "fake"
    model = "fake-default"
    supports_tools = True
    supports_streaming = False

    def __init__(self, replies: list[Any]) -> None:
        self.replies = list(replies)
        self.tools: list[list[Any]] = []
        self.calls: list[list[Any]] = []

    async def chat(self, messages, tools=None, **_kw) -> ChatResponse:  # type: ignore[no-untyped-def]
        self.tools.append(list(tools or []))
        self.calls.append(list(messages))
        reply = self.replies.pop(0) if self.replies else "Done."
        calls = reply if isinstance(reply, list) else []
        return ChatResponse(
            model=self.model,
            content=None if calls else reply,
            tool_calls=calls,
            finish_reason="tool_calls" if calls else "stop",
            usage=Usage(),
        )


def _flow(with_source: bool = False) -> FlowGraph:
    settings = schemas.FlowSettings(
        flow_id=_FLOW_ID,
        name="draft",
        execution_mode="Performance",
        execution_location="local",
        path="/tmp/test_tool_availability",
    )
    flow = FlowGraph(flow_settings=settings, name="draft")
    if with_source:
        flow.add_manual_input(input_schema.NodeManualInput(flow_id=_FLOW_ID, node_id=1, raw_data_format=_rates()))
        flow.get_node(1).get_predicted_schema()
    return flow


def _rates() -> input_schema.RawData:
    return input_schema.RawData(
        columns=[
            input_schema.MinimalFieldInfo(name="currency", data_type="String"),
            input_schema.MinimalFieldInfo(name="rate", data_type="Double"),
        ],
        data=[["USD", "EUR", "USD"], [1.09, 1.0, 1.1]],
    )


def _session(flow: FlowGraph, **kwargs: Any) -> sessions.AgentSession:
    return sessions.AgentSession(
        flow_id=_FLOW_ID,
        user_id=7,
        user_prompt=kwargs.pop("user_prompt", "one row per currency"),
        provider_name="fake",
        snapshot=sessions.capture_graph_snapshot(flow),
        send_values=True,
        **kwargs,
    )


def _add_rates(cid: str = "s") -> ToolCall:
    return ToolCall(
        id=cid,
        name="flowfile.graph.add_manual_input",
        arguments={
            "raw_data_format": {
                "columns": [{"name": "currency", "data_type": "String"}, {"name": "rate", "data_type": "Double"}],
                "data": [["USD", "EUR"], [1.09, 1.0]],
            }
        },
    )


def _add_unique(cid: str = "u") -> ToolCall:
    return ToolCall(
        id=cid,
        name="flowfile.graph.add_unique",
        arguments={"depending_on_id": 1, "unique_input": {"columns": ["currency"], "strategy": "any"}},
    )


def _run(session: sessions.AgentSession, flow: FlowGraph, provider: _Scripted) -> list[Any]:
    sessions.clear_for_tests()
    diff_module.clear_for_tests()

    async def drain() -> list[Any]:
        return [e async for e in run_planner_session(session=session, flow=flow, provider=provider)]

    try:
        return asyncio.run(drain())
    finally:
        sessions.clear_for_tests()
        diff_module.clear_for_tests()


def _names(tools: list[Any]) -> set[str]:
    return {tool.name for tool in tools}


def _enum(tools: list[Any], tool_name: str, field: str) -> list[str]:
    [tool] = [t for t in tools if t.name == tool_name]
    return tool.parameters["properties"][field]["enum"]


def test_a_flow_with_no_step_is_offered_source_steps_and_nothing_that_needs_a_step() -> None:
    full = build_tool_catalog(surface="agent_complex")

    offered = _names(availability.available(full, _EMPTY))

    assert offered == (_SOURCE_TOOLS & _names(full)) | {DESCRIBE_STEP}
    assert offered.isdisjoint(_CHANGING | _READING)


def test_a_step_the_run_staged_counts_as_a_step_of_the_flow() -> None:
    full = build_tool_catalog(surface="agent_complex")

    assert availability.available(full, FlowState(live=0, own=1)) == full
    assert availability.available(full, FlowState(live=3)) == full


def test_a_run_that_only_adds_steps_may_change_only_the_steps_it_added() -> None:
    full = build_tool_catalog(surface="agent_complex")

    before = _names(availability.available(full, FlowState(live=2, adds_only=True)))
    after = _names(availability.available(full, FlowState(live=2, own=1, adds_only=True)))

    assert before == _names(full) - _CHANGING
    assert _READING <= before and "flowfile.graph.add_formula" in before
    assert after == _names(full)


def test_the_classify_and_pick_type_steps_only_list_what_can_be_picked() -> None:
    classify = build_tool_catalog(surface="staged_classify")
    pick = build_tool_catalog(surface="staged_pick_type")

    assert _enum(availability.available(classify, _EMPTY), CLASSIFY_INTENT_TOOL_NAME, "op_kind") == ["add", "other"]
    picked = _enum(availability.available(pick, _EMPTY), PICK_NODE_TYPE_TOOL_NAME, "node_type")
    assert set(picked) == set(get_source_node_types()) & set(PICKABLE_NODE_TYPES)
    only_adds = availability.available(classify, FlowState(live=2, adds_only=True))
    assert _enum(only_adds, CLASSIFY_INTENT_TOOL_NAME, "op_kind") == ["add", "other"]
    assert "only adds steps" in only_adds[0].description
    # with a step to work on, the registry's own specs go out untouched
    assert availability.available(classify, FlowState(live=1)) == classify
    assert _enum(classify, CLASSIFY_INTENT_TOOL_NAME, "op_kind") == list(OP_KIND_NAMES)
    assert _enum(pick, PICK_NODE_TYPE_TOOL_NAME, "node_type") == list(PICKABLE_NODE_TYPES)


@pytest.mark.parametrize(
    ("tool", "arguments"),
    [
        ("flowfile.schema.read_node_schema", {"node_id": 0}),
        ("flowfile.schema.read_node_preview", {"node_id": 0}),
        ("flowfile.graph.update_node_settings", {"node_id": 0}),
        ("flowfile.graph.connect", {"from_node_id": 0, "to_node_id": 1}),
        ("flowfile.graph.add_formula", {}),
        (CLASSIFY_INTENT_TOOL_NAME, {"op_kind": "modify"}),
        (PICK_NODE_TYPE_TOOL_NAME, {"node_type": "filter"}),
    ],
)
def test_a_call_with_nothing_to_work_on_is_refused_in_one_sentence_naming_the_way_on(tool, arguments) -> None:
    said = availability.refusal(tool, arguments, _EMPTY)

    assert said is not None and "add a source step first" in said and "catalog_reader" in said
    assert availability.refusal(tool, arguments, FlowState(live=0, own=1)) is None


def test_a_call_that_fits_the_flow_is_not_refused() -> None:
    assert availability.refusal("flowfile.graph.add_catalog_reader", {"catalog_table_id": 31}, _EMPTY) is None
    assert availability.refusal(CLASSIFY_INTENT_TOOL_NAME, {"op_kind": "add"}, _EMPTY) is None
    assert availability.refusal(PICK_NODE_TYPE_TOOL_NAME, {"node_type": "read"}, _EMPTY) is None
    only_adds = FlowState(live=2, adds_only=True)
    assert availability.refusal("flowfile.graph.add_filter", {}, only_adds) is None
    assert "only adds steps" in (availability.refusal("flowfile.graph.delete_node", {"node_id": 1}, only_adds) or "")


def test_the_system_prompt_describes_the_tools_offered_and_no_other() -> None:
    full = build_tool_catalog(surface="agent_complex")
    offered = availability.available(full, _EMPTY)

    whole = assemble_system_prompt("agent_complex", formula_reference=True)
    narrowed = assemble_system_prompt("agent_complex", formula_reference=True, offered=offered)

    # a prompt built for a selection leaves the bullets on a listed table to the message that lists the tables
    rules = catalog_table_rules().splitlines()
    every = assemble_system_prompt("agent_complex", formula_reference=True, offered=full)
    assert every == "".join(line for line in whole.splitlines(keepends=True) if line.rstrip("\n") not in rules)
    assert len(rules) == 4 and all(rule in whole for rule in rules)
    assert "### flowfile.graph.add_catalog_reader" in narrowed
    for absent in ("### flowfile.graph.add_formula", "### flowfile.graph.connect", "### flowfile.schema.read_"):
        assert absent in whole and absent not in narrowed
    assert "## Formula functions" in whole and "## Formula functions" not in narrowed
    assert len(narrowed) < len(whole) / 2


def test_the_pick_type_prompt_describes_the_node_types_in_the_offered_enum() -> None:
    pick = availability.available(build_tool_catalog(surface="staged_pick_type"), _EMPTY)

    whole = assemble_system_prompt("agent_staged", stage="pick_type")
    narrowed = assemble_system_prompt("agent_staged", stage="pick_type", offered=pick)

    assert "(node_type: `read`)" in narrowed and "(node_type: `filter`)" not in narrowed
    assert "(node_type: `filter`)" in whole
    assert (
        assemble_system_prompt(
            "agent_staged", stage="pick_type", offered=build_tool_catalog(surface="staged_pick_type")
        )
        == whole
    )


def test_the_staged_steps_of_a_run_follow_the_flow_as_it_fills() -> None:
    flow = _flow()
    session = _session(flow, surface="agent_staged", stage="classify")

    classify, _ = turn_tools(session, flow)
    assert _enum(classify, CLASSIFY_INTENT_TOOL_NAME, "op_kind") == ["add", "other"]
    session.stage = "pick_type"
    pick, _ = turn_tools(session, flow)
    assert "filter" not in _enum(pick, PICK_NODE_TYPE_TOOL_NAME, "node_type")

    session.staged_node_ids = [1]
    assert flow_state(flow, session) == FlowState(live=0, own=1)
    pick, _ = turn_tools(session, flow)
    assert _enum(pick, PICK_NODE_TYPE_TOOL_NAME, "node_type") == list(PICKABLE_NODE_TYPES)
    session.stage = "classify"
    classify, _ = turn_tools(session, flow)
    assert _enum(classify, CLASSIFY_INTENT_TOOL_NAME, "op_kind") == list(OP_KIND_NAMES)


def test_a_question_about_the_data_is_not_offered_a_change_to_a_step_that_was_there() -> None:
    flow = _flow(with_source=True)
    session = _session(flow, surface="agent_staged", stage="classify", adds_only=True)

    classify, _ = turn_tools(session, flow)
    assert _enum(classify, CLASSIFY_INTENT_TOOL_NAME, "op_kind") == ["add", "other"]
    session.stage = "pick_type"
    pick, _ = turn_tools(session, flow)
    assert _enum(pick, PICK_NODE_TYPE_TOOL_NAME, "node_type") == list(PICKABLE_NODE_TYPES)


def test_a_plan_that_starts_with_a_transform_on_an_empty_flow_is_not_followed_past_classify() -> None:
    flow = _flow()
    session = _session(flow, surface="agent_staged", stage="classify")
    session.messages = _build_initial_messages(flow, session)

    session.plan_steps = ["`formula` — convert the rate"]
    assert _follow_plan_step(session, flow) is None and session.stage == "classify"

    session.plan_steps = ["`manual_input` — the rates"]
    advanced = _follow_plan_step(session, flow)
    assert advanced is not None and session.stage == "fill_settings"


def test_the_message_of_an_empty_flow_says_it_is_empty_and_starts_with_a_source() -> None:
    flow = _flow()
    session = _session(flow, surface="agent_complex")

    system, user = _build_initial_messages(flow, session)

    assert user.content.startswith(
        "## The flow you are editing\ndraft\nThis flow is empty. There are no existing nodes"
    )
    assert "Start by adding a source step" in user.content
    assert "(empty)" not in user.content and "## User request" not in user.content
    assert user.content.rstrip().endswith("## Goal\n\none row per currency")
    assert "### flowfile.graph.add_unique" not in system.content


def test_the_message_of_a_flow_with_steps_names_it_as_the_flow_being_edited() -> None:
    flow = _flow(with_source=True)
    session = _session(flow, surface="agent_complex")

    system, user = _build_initial_messages(flow, session)

    assert user.content.startswith(
        "## The flow you are editing\ndraft (1 step). What is listed here is all this flow holds."
    )
    assert "is background unless it is in this flow" in user.content
    assert "## Subgraph" in user.content and "type=manual_input" in user.content
    assert "## User request" not in user.content
    assert "### flowfile.graph.add_unique" in system.content


def test_single_shot_full_starts_an_empty_flow_from_a_source_and_builds_on_it_in_the_same_run() -> None:
    flow = _flow()
    session = _session(flow, surface="agent_complex", max_steps=5)
    provider = _Scripted([[_add_rates()], [_add_unique()], "Staged the rates and one row per currency."])

    events = _run(session, flow, provider)

    first, second = _names(provider.tools[0]), _names(provider.tools[1])
    assert first - _SOURCE_TOOLS == {DESCRIBE_STEP, PLACE_STEP} and first.isdisjoint(_CHANGING | _READING)
    assert {"flowfile.graph.add_unique", *_CHANGING, *_READING} <= second
    assert "### flowfile.graph.add_unique" not in provider.calls[0][0].content
    assert "### flowfile.graph.add_unique" in provider.calls[1][0].content
    [complete] = [e for e in events if e.event == "complete"]
    source, unique = complete.payload["diff_payload"]["additions"]
    assert (source["node_type"], unique["node_type"]) == ("manual_input", "unique")
    assert unique["insertion_context"]["upstream_node_ids"] == [source["settings"]["node_id"]]
    assert not [e for e in events if e.event == "tool_call_rejected"]


def test_a_source_and_a_transform_in_one_reply_are_both_staged() -> None:
    flow = _flow()
    session = _session(flow, surface="agent_complex", max_steps=4)
    provider = _Scripted([[_add_rates(), _add_unique()], "Staged both."])

    events = _run(session, flow, provider)

    [complete] = [e for e in events if e.event == "complete"]
    assert [a["node_type"] for a in complete.payload["diff_payload"]["additions"]] == ["manual_input", "unique"]
    assert not [e for e in events if e.event == "tool_call_rejected"]


def test_a_read_of_a_step_on_an_empty_flow_is_refused_before_it_is_dispatched_and_the_run_goes_on() -> None:
    flow = _flow()
    session = _session(flow, surface="agent_complex", max_steps=5)
    read = ToolCall(id="r", name="flowfile.schema.read_node_schema", arguments={"node_id": 0})
    provider = _Scripted([[read], [_add_rates()], "Staged the rates."])

    events = _run(session, flow, provider)

    [refused] = [e for e in events if e.event == "tool_call_rejected"]
    assert refused.payload["reason"] == "not_available"
    assert "add a source step first" in refused.payload["detail"]
    told = [m for m in provider.calls[1] if m.role == "tool"]
    assert told and "refusal: not_available" in told[-1].content
    [complete] = [e for e in events if e.event == "complete"]
    assert [a["node_type"] for a in complete.payload["diff_payload"]["additions"]] == ["manual_input"]
    assert complete.payload["stopped_early"] is False


def test_a_change_picked_on_an_empty_flow_at_classify_is_refused_and_the_run_can_still_answer() -> None:
    flow = _flow()
    session = _session(flow, surface="agent_staged", stage="classify", max_steps=5)
    modify = ToolCall(id="c1", name=CLASSIFY_INTENT_TOOL_NAME, arguments={"op_kind": "modify", "rationale": "fix it"})
    other = ToolCall(
        id="c2",
        name=CLASSIFY_INTENT_TOOL_NAME,
        arguments={"op_kind": "other", "rationale": "The flow has no step to change. Which table should it read?"},
    )
    provider = _Scripted([[modify], [other]])

    events = _run(session, flow, provider)

    assert _enum(provider.tools[0], CLASSIFY_INTENT_TOOL_NAME, "op_kind") == ["add", "other"]
    [refused] = [e for e in events if e.event == "tool_call_rejected"]
    assert refused.payload["reason"] == "not_available"
    assert session.stage == "classify" and not session.staged_results
    assert len(provider.calls) == 2
