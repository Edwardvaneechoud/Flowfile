"""Faults measured in the canvas agent, one test each.

Every test drives the real planner loop and executor with a scripted
provider; no model is called.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterator
from typing import Any

import pytest

from flowfile_core.ai import diff as diff_module
from flowfile_core.ai import sessions
from flowfile_core.ai.agents.live_observation import ObservationResult, format_observation_block
from flowfile_core.ai.agents.planner import PlannerEvent, run_planner_session
from flowfile_core.ai.agents.planner.loop import _observation_for_model
from flowfile_core.ai.providers.base import ChatResponse, ToolCall, Usage
from flowfile_core.ai.streaming import format_sse_planner_event
from flowfile_core.ai.tools.meta_ops import (
    CLASSIFY_INTENT_TOOL_NAME,
    EMIT_PLAN_TOOL_NAME,
    PICK_NODE_TYPE_TOOL_NAME,
    PICK_UPSTREAM_TOOL_NAME,
)
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
from flowfile_core.schemas import input_schema, schemas, transform_schema

_UPDATE = "flowfile.graph.update_node_settings"


def _manual_input(flow: FlowGraph, node_id: int, columns: list[tuple[str, str]], data: list[list[Any]]) -> None:
    flow.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=flow.flow_id,
            node_id=node_id,
            raw_data_format=input_schema.RawData(
                columns=[input_schema.MinimalFieldInfo(name=n, data_type=t) for n, t in columns],
                data=data,
            ),
        )
    )
    flow.get_node(node_id).get_predicted_schema()


def _make_flow(*, with_date: bool = False) -> FlowGraph:
    flow = FlowGraph(
        flow_settings=schemas.FlowSettings(
            flow_id=1, execution_mode="Performance", execution_location="local", path="/tmp/test_planner_faults"
        ),
        name="planner_faults",
    )
    columns = [("order_id", "Integer"), ("region", "String"), ("amount", "Double")]
    data: list[list[Any]] = [[1, 2, 3], ["EU", "US", "EU"], [10.0, 20.0, 30.0]]
    if with_date:
        columns.append(("order_date", "Date"))
        data.append(["2024-01-02", "2024-01-03", "2024-01-04"])
    _manual_input(flow, 1, columns, data)
    return flow


def _connect(flow: FlowGraph, from_id: int, to_id: int) -> None:
    add_connection(
        flow,
        input_schema.NodeConnection.create_from_simple_input(
            from_id=from_id, to_id=to_id, input_type="input-0", output_handle="output-0"
        ),
    )


def _filter_settings(region: str, **ids: Any) -> dict[str, Any]:
    return {
        **ids,
        "depending_on_id": 1,
        "filter_input": {"filter_type": "advanced", "advanced_filter": f"[region]=='{region}'"},
    }


def _make_flow_with_filter() -> FlowGraph:
    flow = _make_flow()
    flow.add_filter(input_schema.NodeFilter(**_filter_settings("EU", flow_id=1, node_id=2)))
    _connect(flow, 1, 2)
    flow.get_node(2).get_predicted_schema()
    return flow


def _session(flow: FlowGraph, surface: str, *, stage: str = "classify") -> sessions.AgentSession:
    sess = sessions.AgentSession(
        flow_id=flow.flow_id,
        user_id=1,
        user_prompt="change the flow",
        surface=surface,  # type: ignore[arg-type]
        provider_name="fake",
        snapshot=sessions.capture_graph_snapshot(flow),
        max_steps=24,
    )
    sess.stage = stage  # type: ignore[assignment]
    return sess


class _Step:
    def __init__(self, *, tool_calls: list[ToolCall] | None = None, content: str | None = None) -> None:
        self.tool_calls = tool_calls or []
        self.content = content


class _ScriptedProvider:
    name = "fake"
    model = "fake-default"
    supports_tools = True
    supports_streaming = True

    def __init__(self, steps: list[_Step]) -> None:
        self._steps = list(steps)

    async def chat(self, messages: list[Any], tools: list[Any] | None = None, max_tokens: int | None = None,
                   response_format: dict[str, Any] | None = None, **_: Any) -> ChatResponse:
        if not self._steps:
            raise AssertionError("scripted provider exhausted")
        step = self._steps.pop(0)
        return ChatResponse(
            model=self.model,
            content=step.content,
            tool_calls=step.tool_calls,
            finish_reason="tool_calls" if step.tool_calls else "stop",
            usage=Usage(),
        )

    def stream(self, *_a: Any, **_k: Any):  # pragma: no cover
        raise AssertionError("planner must use chat(), not stream()")


def _call(name: str, args: dict[str, Any], call_id: str = "c") -> _Step:
    return _Step(tool_calls=[ToolCall(id=call_id, name=name, arguments=args)])


def _classify(op_kind: str) -> _Step:
    return _call(CLASSIFY_INTENT_TOOL_NAME, {"op_kind": op_kind, "rationale": op_kind})


def _add_cycle(node_type: str, upstream: int | None, fill_args: dict[str, Any]) -> list[_Step]:
    steps = [_classify("add"), _call(PICK_NODE_TYPE_TOOL_NAME, {"node_type": node_type, "rationale": "x"})]
    if upstream is not None:
        steps.append(_call(PICK_UPSTREAM_TOOL_NAME, {"upstream_node_ids": [upstream], "rationale": "x"}))
    steps.append(_call(f"flowfile.graph.add_{node_type}", fill_args))
    return steps


def _run(sess: sessions.AgentSession, flow: FlowGraph, steps: list[_Step]) -> list[PlannerEvent]:
    async def _drain() -> list[PlannerEvent]:
        return [e async for e in run_planner_session(session=sess, flow=flow, provider=_ScriptedProvider(steps))]

    return asyncio.run(_drain())


def _named(events: list[PlannerEvent], name: str) -> list[PlannerEvent]:
    return [e for e in events if e.event == name]


_EU_FILTER = {"filter_input": {"filter_type": "advanced", "advanced_filter": "[region]=='EU'"}}


@pytest.fixture(autouse=True)
def _reset_stores() -> Iterator[None]:
    sessions.clear_for_tests()
    diff_module.clear_for_tests()
    yield
    sessions.clear_for_tests()
    diff_module.clear_for_tests()


def test_live_sample_rows_with_a_date_reach_the_event_stream() -> None:
    flow = _make_flow(with_date=True)
    sess = _session(flow, "agent_live")

    events = _run(sess, flow, [*_add_cycle("filter", 1, _EU_FILTER), _Step(content="Done.")])

    applied = _named(events, "tool_call_applied")
    assert applied and applied[0].payload["sample_rows"][0]["order_date"] == "2024-01-02"
    for event in events:
        format_sse_planner_event(event.event, event.payload, session_id="s", step_count=1)


def test_live_sends_no_rows_and_no_error_text_to_the_model_with_values_off() -> None:
    flow = _make_flow()
    sess = _session(flow, "agent_live")
    sess.send_values = False

    events = _run(sess, flow, [*_add_cycle("filter", 1, _EU_FILTER), _Step(content="Done.")])

    assert _named(events, "tool_call_applied")[0].payload["sample_rows"]  # the person still sees the rows
    replies = "\n".join(m.content or "" for m in sess.messages if m.role == "tool")
    assert "Step on node" in replies and "Sample (" not in replies and "amount=" not in replies
    failed = ObservationResult(
        success=False, node_id=2, node_type="filter", error_kind="ComputeError", error_message='values: ["ERR-x1"]'
    )
    block = format_observation_block(_observation_for_model(failed, False))
    assert "ComputeError:" in block and "ERR-x1" not in block


def test_live_applies_at_once_a_read_of_a_file_the_person_named(tmp_path) -> None:
    path = tmp_path / "returns.csv"
    path.write_text("order_id,reason\n1,late\n2,damaged\n")
    flow = _make_flow()
    sess = _session(flow, "agent_live")
    sess.user_prompt = f"add the returns in {path}"
    sessions.register_session(sess)
    read = {"received_file": {"path": str(path), "file_type": "csv"}}

    events = _run(sess, flow, [*_add_cycle("read", None, read), _Step(content="Done.")])

    assert not _named(events, "tool_call_staged"), [e.payload for e in _named(events, "tool_call_staged")]
    assert [e.payload["name"] for e in _named(events, "tool_call_applied")] == ["flowfile.graph.add_read"]


def test_complex_join_takes_the_left_input_the_model_names() -> None:
    flow = _make_flow()
    sess = _session(flow, "agent_complex")
    customers = {
        "raw_data_format": {
            "columns": [{"name": "order_id", "data_type": "Integer"}, {"name": "segment", "data_type": "String"}],
            "data": [[1, 2], ["retail", "trade"]],
        }
    }
    join = {
        "left_input_node_id": 1,
        "right_input_node_id": 2,
        "join_input": {
            "join_mapping": [{"left_col": "order_id", "right_col": "order_id"}],
            "left_select": [], "right_select": [], "how": "inner",
        },
    }

    events = _run(sess, flow, [
        _call("flowfile.graph.add_manual_input", customers, "read"),
        _call("flowfile.graph.add_join", join, "join"),
        _Step(content="Joined."),
    ])

    assert not _named(events, "tool_call_rejected"), [e.payload for e in _named(events, "tool_call_rejected")]
    graph_diff = diff_module.get_diff(sess.diff_id)
    join_add = next(a for a in graph_diff.additions if a.node_type == "join")
    assert join_add.insertion_context.upstream_node_ids == [1]
    assert join_add.insertion_context.right_input_node_id == 2


def test_a_staged_change_re_connects_its_node() -> None:
    flow = _make_flow()
    group_by = input_schema.NodeGroupBy(
        flow_id=1, node_id=2, depending_on_id=1,
        groupby_input=transform_schema.GroupByInput(agg_cols=[
            transform_schema.AggColl(old_name="region", agg="groupby"),
            transform_schema.AggColl(old_name="amount", agg="sum"),
        ]),
    )
    flow.add_group_by(group_by)
    _connect(flow, 1, 2)
    _manual_input(flow, 3, [("order_id", "Integer"), ("segment", "String"), ("amount", "Double")],
                  [[1, 2], ["retail", "trade"], [5.0, 6.0]])
    sess = _session(flow, "agent_staged")
    by_segment = {
        "node_id": 2,
        "settings": {
            "depending_on_id": 3,
            "groupby_input": {"agg_cols": [
                {"old_name": "segment", "agg": "groupby"}, {"old_name": "amount", "agg": "sum"},
            ]},
        },
    }

    events = _run(sess, flow, [_classify("modify"), _call(_UPDATE, by_segment), _classify("other"),
                               _Step(content="Grouped by segment.")])

    assert not _named(events, "tool_call_rejected"), [e.payload for e in _named(events, "tool_call_rejected")]
    graph_diff = diff_module.get_diff(sess.diff_id)
    assert len(graph_diff.modifications) == 1
    diff_module.apply_diff(flow, graph_diff)
    assert [n.node_id for n in flow.get_node(2).node_inputs.main_inputs] == [3]
    assert {c.column_name for c in flow.get_node(2).get_predicted_schema(force=True)} == {"segment", "amount_sum"}


def test_a_planned_settings_change_is_ticked_off() -> None:
    flow = _make_flow_with_filter()
    sess = _session(flow, "agent_staged", stage="plan")
    plan = "## Current state\n\nOne filter.\n\n## Proposed changes\n\n1. filter — keep US rows instead of EU.\n"

    events = _run(sess, flow, [
        _call(EMIT_PLAN_TOOL_NAME, {"plan": plan, "rationale": "x"}),
        _classify("modify"),
        _call(_UPDATE, {"flow_id": 1, "node_id": 2, "settings": _filter_settings("US", flow_id=1, node_id=2)}),
        _classify("other"),
        _Step(content="Now US rows only."),
    ])

    nudges = [e for e in _named(events, "info") if "pending steps" in str(e.payload.get("message"))]
    assert not nudges
    assert _named(events, "complete")[-1].payload["op_count"] == 1


def test_a_live_add_is_not_counted_as_a_failed_round() -> None:
    flow = _make_flow()
    sess = _session(flow, "agent_live")

    events = _run(sess, flow, [*_add_cycle("filter", 1, _EU_FILTER), _Step(content="Done.")])

    assert _named(events, "tool_call_applied")
    assert not _named(events, "retry")


def test_a_live_change_says_it_was_applied() -> None:
    flow = _make_flow_with_filter()
    sess = _session(flow, "agent_live")

    events = _run(sess, flow, [
        _classify("modify"),
        _call(_UPDATE, {"flow_id": 1, "node_id": 2, "settings": _filter_settings("US", flow_id=1, node_id=2)}),
        _classify("other"),
        _Step(content="Now US rows only."),
    ])

    assert not _named(events, "tool_call_staged")
    applied = _named(events, "tool_call_applied")
    assert [(e.payload["name"], e.payload["node_id"]) for e in applied] == [(_UPDATE, 2)]
    complete = _named(events, "complete")[-1].payload
    assert complete["diff_id"] is None
    assert [a["node_id"] for a in complete["applied"]] == [2]


def test_a_plan_written_as_text_runs_and_one_call_is_taken_per_reply() -> None:
    flow = _make_flow()
    sess = _session(flow, "agent_staged", stage="plan")
    plan_text = (
        "## Current state\n\nOrders.\n\n## Proposed changes\n\n1. filter — keep EU rows.\n"
        "   *Why*: asked.\n\nI will now proceed to stage 1."
    )
    two_classifies = _Step(tool_calls=[
        ToolCall(id="a", name=CLASSIFY_INTENT_TOOL_NAME, arguments={"op_kind": "add", "rationale": "x"}),
        ToolCall(id="b", name=CLASSIFY_INTENT_TOOL_NAME, arguments={"op_kind": "add", "rationale": "x"}),
    ])

    events = _run(sess, flow, [
        _Step(content=plan_text),
        two_classifies,
        _call(PICK_NODE_TYPE_TOOL_NAME, {"node_type": "filter", "rationale": "x"}),
        _call(PICK_UPSTREAM_TOOL_NAME, {"upstream_node_ids": [1], "rationale": "x"}),
        _call("flowfile.graph.add_filter", _EU_FILTER),
        _classify("other"),
        _Step(content="Kept EU rows."),
    ])

    assert [e.payload.get("plan_step_count") for e in _named(events, "stage_advanced") if e.payload.get("plan")] == [1]
    proposed = [e.payload["id"] for e in _named(events, "tool_call_proposed")]
    assert "a" in proposed and "b" not in proposed
    assert _named(events, "complete")[-1].payload["op_count"] == 1


def test_a_failed_run_keeps_what_it_staged_and_says_it_stopped_early() -> None:
    flow = _make_flow()
    sess = _session(flow, "agent_staged")
    customers = {
        "raw_data_format": {
            "columns": [{"name": "order_id", "data_type": "Integer"}],
            "data": [[1, 2]],
        }
    }
    ghost = {"filter_input": {"filter_type": "basic", "basic_filter": {"field": "ghost", "operator": "==", "value": "x"}}}

    events = _run(sess, flow, [
        *_add_cycle("manual_input", None, customers),
        *_add_cycle("filter", 2, ghost),
        _call("flowfile.graph.add_filter", ghost),
        _call("flowfile.graph.add_filter", ghost),
    ])

    assert not _named(events, "error")
    complete = events[-1]
    assert complete.event == "complete" and complete.payload["stopped_early"] is True
    app_line, stopped_line = complete.payload["rationale"].split("\n")[:2]
    assert app_line.startswith("Adds 1 step: ")
    assert stopped_line.startswith("Stopped early: its last 3 attempts at this step were refused")
    assert [a["node_type"] for a in complete.payload["diff_payload"]["additions"]] == ["manual_input"]


def test_a_change_without_flow_id_in_its_settings_is_staged() -> None:
    flow = _make_flow_with_filter()
    sess = _session(flow, "agent_complex")

    events = _run(sess, flow, [
        _call(_UPDATE, {"flow_id": 1, "node_id": 2, "settings": _filter_settings("US")}),
        _Step(content="Now US rows only."),
    ])

    assert not _named(events, "tool_call_rejected"), [e.payload for e in _named(events, "tool_call_rejected")]
    assert [e.payload["node_id"] for e in _named(events, "tool_call_staged")] == [2]
    json.dumps(_named(events, "complete")[-1].payload)


def test_live_sends_no_rows_and_no_error_text_while_the_flow_keeps_a_column_back() -> None:
    observed = ObservationResult(
        success=False,
        node_id=2,
        node_type="filter",
        error_kind="ComputeError",
        error_message='email: "a@b.com"',
        sample_rows=[{"email": "a@b.com"}],
    )
    block = format_observation_block(_observation_for_model(observed, True, ["email"]))
    assert "ComputeError:" in block and "a@b.com" not in block
