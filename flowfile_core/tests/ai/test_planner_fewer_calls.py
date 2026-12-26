"""The staged canvas agent: fewer calls, less text in each call, progress shown sooner.

The loop tests drive the real planner loop and executor with a scripted provider; no model is called.
"""

from __future__ import annotations

import asyncio
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from flowfile_core.ai import diff as diff_module
from flowfile_core.ai import sessions
from flowfile_core.ai.agents.planner import PlannerEvent, plan_ledger, run_planner_session
from flowfile_core.ai.context import builder
from flowfile_core.ai.providers.base import ChatResponse, ToolCall, Usage
from flowfile_core.ai.tools import node_docs, registry, step_menu
from flowfile_core.ai.tools.meta_ops import (
    CLASSIFY_INTENT_TOOL_NAME,
    EMIT_PLAN_TOOL_NAME,
    PICK_NODE_TYPE_TOOL_NAME,
    PICK_UPSTREAM_TOOL_NAME,
    PICKABLE_NODE_TYPES,
)
from flowfile_core.configs import node_store
from flowfile_core.flowfile.flow_graph import FlowGraph
from flowfile_core.schemas import input_schema, schemas

_ADD_FILTER = "flowfile.graph.add_filter"


def _make_flow() -> FlowGraph:
    flow = FlowGraph(
        flow_settings=schemas.FlowSettings(
            flow_id=1, execution_mode="Performance", execution_location="local", path="/tmp/test_planner_fewer_calls"
        ),
        name="planner_fewer_calls",
    )
    flow.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=1,
            node_id=1,
            raw_data_format=input_schema.RawData(
                columns=[
                    input_schema.MinimalFieldInfo(name="order_id", data_type="Integer"),
                    input_schema.MinimalFieldInfo(name="region", data_type="String"),
                    input_schema.MinimalFieldInfo(name="amount", data_type="Double"),
                ],
                data=[[1, 2, 3], ["EU", "US", "EU"], [10.0, 20.0, 30.0]],
            ),
        )
    )
    flow.get_node(1).get_predicted_schema()
    return flow


def _session(flow: FlowGraph) -> sessions.AgentSession:
    return sessions.AgentSession(
        flow_id=flow.flow_id,
        user_id=1,
        user_prompt="keep the EU orders",
        surface="agent_staged",
        provider_name="fake",
        snapshot=sessions.capture_graph_snapshot(flow),
        max_steps=24,
    )


class _ScriptedProvider:
    name = "fake"
    model = "fake-default"
    supports_tools = True
    supports_streaming = True

    def __init__(self, steps: list[list[ToolCall] | str]) -> None:
        self._steps = list(steps)
        self.calls: list[dict[str, Any]] = []

    async def chat(self, messages: list[Any], tools: list[Any] | None = None, **_: Any) -> ChatResponse:
        self.calls.append({"messages": list(messages), "tools": [t.name for t in tools or []]})
        if not self._steps:
            raise AssertionError("scripted provider exhausted")
        step = self._steps.pop(0)
        content, tool_calls = (step, []) if isinstance(step, str) else (None, step)
        return ChatResponse(
            model=self.model,
            content=content,
            tool_calls=tool_calls,
            finish_reason="tool_calls" if tool_calls else "stop",
            usage=Usage(),
        )

    def stream(self, *_a: Any, **_k: Any):  # pragma: no cover
        raise AssertionError("planner must use chat(), not stream()")


def _call(name: str, args: dict[str, Any], call_id: str = "c") -> list[ToolCall]:
    return [ToolCall(id=call_id, name=name, arguments=args)]


def _plan(*steps: str) -> list[ToolCall]:
    body = "\n".join(f"{i}. {step}" for i, step in enumerate(steps, start=1))
    return _call(EMIT_PLAN_TOOL_NAME, {"plan": f"## Proposed changes\n\n{body}\n", "rationale": "the plan"}, "plan")


def _filter(expression: str, call_id: str) -> list[ToolCall]:
    return _call(_ADD_FILTER, {"filter_input": {"filter_type": "advanced", "advanced_filter": expression}}, call_id)


def _upstream(node_id: int, call_id: str) -> list[ToolCall]:
    return _call(PICK_UPSTREAM_TOOL_NAME, {"upstream_node_ids": [node_id], "rationale": "x"}, call_id)


def _other(words: str) -> list[ToolCall]:
    return _call(CLASSIFY_INTENT_TOOL_NAME, {"op_kind": "other", "rationale": words}, "other")


def _run(sess: sessions.AgentSession, flow: FlowGraph, provider: _ScriptedProvider) -> list[PlannerEvent]:
    async def _drain() -> list[PlannerEvent]:
        return [e async for e in run_planner_session(session=sess, flow=flow, provider=provider)]

    return asyncio.run(_drain())


def _named(events: list[PlannerEvent], name: str) -> list[PlannerEvent]:
    return [e for e in events if e.event == name]


@pytest.fixture(autouse=True)
def _reset_stores() -> Iterator[None]:
    sessions.clear_for_tests()
    diff_module.clear_for_tests()
    yield
    sessions.clear_for_tests()
    diff_module.clear_for_tests()


def test_the_catalogue_and_the_prompt_files_are_built_once(monkeypatch: pytest.MonkeyPatch) -> None:
    built: list[str] = []
    real_spec = registry._node_settings_to_tool_spec
    monkeypatch.setattr(registry, "_node_settings_to_tool_spec", lambda nt, cls: built.append(nt) or real_spec(nt, cls))
    registry._CATALOG_CACHE.clear()

    for _ in range(3):
        registry.build_tool_catalog(surface="agent_complex")
    assert built.count("filter") == 1

    monkeypatch.setitem(node_store.CUSTOM_NODE_STORE, "my_custom_udf", object)
    names = {tool.name for tool in registry.build_tool_catalog()}
    assert "flowfile.graph.add_my_custom_udf" in names
    del node_store.CUSTOM_NODE_STORE["my_custom_udf"]
    assert "flowfile.graph.add_my_custom_udf" not in {tool.name for tool in registry.build_tool_catalog()}

    builder._load_prompt.cache_clear()
    reads: list[str] = []
    real_read = Path.read_text
    monkeypatch.setattr(Path, "read_text", lambda self, *a, **k: reads.append(self.name) or real_read(self, *a, **k))
    builder.assemble_system_prompt("agent_staged", stage="classify")
    first = len(reads)
    builder.assemble_system_prompt("agent_staged", stage="classify")
    assert first and len(reads) == first


def test_classify_other_closes_the_run_with_its_own_words() -> None:
    flow = _make_flow()
    sess = _session(flow)
    provider = _ScriptedProvider([
        _call(EMIT_PLAN_TOOL_NAME, {"plan": "User asked a question; no changes.", "rationale": "x"}, "plan"),
        _other("The flow reads three orders."),
        "A reply nobody asked for.",
    ])

    events = _run(sess, flow, provider)

    assert len(provider.calls) == 2
    assert _named(events, "complete")[-1].payload["rationale"] == "The flow reads three orders."
    assert (sess.messages[-1].role, sess.messages[-1].content) == ("assistant", "The flow reads three orders.")


def test_the_run_says_it_started_and_which_plan_step_it_is_on() -> None:
    flow = _make_flow()
    sess = _session(flow)
    provider = _ScriptedProvider([
        _plan("filter — keep EU rows.", "filter — keep orders above 15."),
        _upstream(1, "up1"),
        _filter("[region]=='EU'", "f1"),
        _upstream(2, "up2"),
        _filter("[amount] > 15", "f2"),
        _other("Kept the EU orders above 15."),
    ])

    events = _run(sess, flow, provider)

    assert (events[0].event, events[0].payload["path"]) == ("started", "staged")
    steps = [(e.payload.get("plan_step"), e.payload.get("plan_step_count")) for e in _named(events, "stage_advanced")]
    assert (1, 2) in steps and (2, 2) in steps
    assert _named(events, "complete")[-1].payload["path"] == "staged"


def test_a_planned_add_of_a_known_type_skips_classify_and_pick_type() -> None:
    flow = _make_flow()
    sess = _session(flow)
    provider = _ScriptedProvider([
        _plan("filter — keep EU rows."),
        _upstream(1, "up"),
        _filter("[region]=='EU'", "f"),
        _other("Kept the EU rows."),
    ])

    events = _run(sess, flow, provider)

    offered = [call["tools"] for call in provider.calls]
    assert offered == [[EMIT_PLAN_TOOL_NAME], [PICK_UPSTREAM_TOOL_NAME], [_ADD_FILTER], [CLASSIFY_INTENT_TOOL_NAME]]
    assert _named(events, "complete")[-1].payload["op_count"] == 1

    sess = _session(flow)
    inexact = _ScriptedProvider([_plan("Filter — keep EU rows."), *[_other("Nothing to add.")] * 3])
    _run(sess, flow, inexact)
    assert inexact.calls[1]["tools"] == [CLASSIFY_INTENT_TOOL_NAME]

    sess.plan_steps, sess.plan_completed_ops = ["`filter` — keep EU rows."], []
    assert plan_ledger.next_add_step(sess) == ("`filter` — keep EU rows.", "filter")
    sorted_first = sessions.CompletedOpEntry(tool_name="flowfile.graph.add_sort", node_id=2, summary="x")
    sess.plan_steps, sess.plan_completed_ops = ["filter — keep EU rows.", "sort — by amount."], [sorted_first]
    assert plan_ledger.next_add_step(sess) is None


def test_the_pick_type_prompt_documents_only_the_types_it_can_pick() -> None:
    text = builder.assemble_system_prompt("agent_staged", stage="pick_type")

    pickable = {f"flowfile.graph.add_{nt}" for nt in PICKABLE_NODE_TYPES}
    assert "### flowfile.graph.add_filter  (node_type: `filter`)" in text
    for tool in registry.build_tool_catalog(surface="agent_complex"):
        if tool.name not in pickable:
            assert f"### {tool.name}\n" not in text and f"### {tool.name} " not in text, tool.name


def _classify_add(call_id: str) -> list[ToolCall]:
    return _call(CLASSIFY_INTENT_TOOL_NAME, {"op_kind": "add", "rationale": "x"}, call_id)


def _pick(node_type: str, call_id: str) -> list[ToolCall]:
    return _call(PICK_NODE_TYPE_TOOL_NAME, {"node_type": node_type, "rationale": "x"}, call_id)


def _in_full(system: str) -> set[str]:
    return set(re.findall(r"(?m)^### flowfile\.graph\.add_\w+  \(node_type: `(\w+)`\)$", system))


def _systems(plan: list[ToolCall], *more: list[ToolCall]) -> list[str]:
    """The system prompt of each call of a run on the one-step flow that plans, classifies an add and goes on."""
    flow = _make_flow()
    provider = _ScriptedProvider([plan, _classify_add("c1"), *more, *[_other("done")] * 4])
    _run(_session(flow), flow, provider)
    return [call["messages"][0].content for call in provider.calls]


def test_the_pick_type_call_gets_one_line_per_type_and_in_full_what_the_flow_holds_or_the_plan_names() -> None:
    pick, _, fill = _systems(_plan("Total the amount with a group by."), _pick("filter", "p1"), _upstream(1, "u1"))[2:5]

    listed = re.findall(r"(?m)^- `(\w+)`: \S", pick.partition("\n## Tool catalog\n")[2].partition("\n## ")[0])
    assert sorted(listed) == sorted(PICKABLE_NODE_TYPES)
    assert _in_full(pick) == {"manual_input", "group_by"}
    assert "one line per node type" in pick and "every registered Flowfile" not in pick
    assert "## Important: enum is" in pick and "## Join vs cross_join" in pick and "<!--" not in pick
    # what choosing left out comes with the stage that fills the settings in
    said = node_docs.NODE_LONG_DESCRIPTIONS["filter"]
    assert said.strip() in fill and said.strip() not in pick


def test_the_pick_type_call_starts_the_same_for_every_flow_that_holds_a_step() -> None:
    one, two = (_systems(_plan(words))[2] for words in ("Order the rows.", "Total it with `group_by`."))

    assert _in_full(one) != _in_full(two)
    assert one.partition(builder._TYPES_IN_FULL_HEADING)[0] == two.partition(builder._TYPES_IN_FULL_HEADING)[0]


def test_with_the_switch_off_the_pick_type_call_gets_every_type_in_full(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(step_menu, "PICK_BY_LINE", False)

    pick = _systems(_plan("Total the amount with a group by."))[2]

    assert _in_full(pick) == set(PICKABLE_NODE_TYPES)
    assert pick == builder.assemble_system_prompt("agent_staged", stage="pick_type")
    assert "every registered Flowfile" in " ".join(pick.split()) and "one line per node type" not in pick


@pytest.mark.parametrize("by_line", [True, False])
def test_a_type_that_turns_out_wrong_can_be_picked_again(monkeypatch: pytest.MonkeyPatch, by_line: bool) -> None:
    monkeypatch.setattr(step_menu, "PICK_BY_LINE", by_line)
    flow = _make_flow()
    sess = _session(flow)
    steps = [_plan("Keep the EU orders."), _classify_add("c1"), _pick("sort", "p1"), _pick("filter", "p2")]
    provider = _ScriptedProvider([*steps, _upstream(1, "u1"), _filter("[region]=='EU'", "f1"), *[_other("done")] * 3])

    _run(sess, flow, provider)

    assert [entry.tool_name for entry in sess.staged_results] == [_ADD_FILTER]


def test_no_line_of_the_pick_type_call_is_cut() -> None:
    pickable = {f"flowfile.graph.add_{node_type}" for node_type in PICKABLE_NODE_TYPES}
    tools = [tool for tool in registry.build_tool_catalog() if tool.name in pickable]

    assert not [line for line in step_menu.pick_lines(tools) if line.endswith("...")]
    assert set(step_menu._PICK_ABOUT) <= set(PICKABLE_NODE_TYPES)


def test_the_live_only_block_goes_to_live_runs_only() -> None:
    staged = builder.assemble_system_prompt("agent_staged", stage="fill_settings", picked_node_type="filter")
    live = builder.assemble_system_prompt("agent_live", stage="fill_settings", picked_node_type="filter")

    assert "## Reading runtime feedback" not in staged
    assert "## Reading runtime feedback" in live


def test_older_tool_results_go_as_one_line_and_the_session_keeps_them_whole() -> None:
    flow = _make_flow()
    sess = _session(flow)
    provider = _ScriptedProvider([
        _plan("filter — keep EU rows.", "filter — keep orders above 15.", "filter — keep orders below 40."),
        _upstream(1, "up1"),
        _filter("[region]=='EU'", "f1"),
        _upstream(2, "up2"),
        _filter("[amount] > 15", "f2"),
        _upstream(3, "up3"),
        _filter("[amount] < 40", "f3"),
        _other("Kept the EU orders between 15 and 40."),
    ])

    _run(sess, flow, provider)

    def tool_reply(messages: list[Any], call_id: str) -> str:
        return next(m.content for m in messages if m.role == "tool" and m.tool_call_id == call_id)

    sent = provider.calls[-1]["messages"]
    assert "settings:" not in tool_reply(sent, "f1") and "\n" not in tool_reply(sent, "f1")
    assert len(tool_reply(sent, "f1")) <= 200
    assert "settings:" in tool_reply(sent, "f3")
    assert "## Proposed changes" in tool_reply(sent, "plan")
    assert "settings:" in tool_reply(sess.messages, "f1")
