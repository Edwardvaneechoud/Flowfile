"""A run may read, change and withdraw the steps it staged itself, ends in words a person can read, and puts what the
person should know on the change it offers. The planner loop and the executor are real; the model is scripted."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from flowfile_core.ai import diff as diff_module
from flowfile_core.ai import sessions
from flowfile_core.ai.agents.planner import PlannerEvent, run_planner_session
from flowfile_core.ai.agents.planner import loop as loop_module
from flowfile_core.ai.providers.base import ChatResponse, ToolCall, Usage
from flowfile_core.ai.tools.executor import InsertionContext, execute_tool_call
from flowfile_core.ai.tools.meta_ops import (
    CLASSIFY_INTENT_TOOL_NAME,
    PICK_NODE_TYPE_TOOL_NAME,
    PICK_UPSTREAM_TOOL_NAME,
)
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
from flowfile_core.schemas import input_schema, schemas

_ADD = "flowfile.graph.add_"
_UPDATE = "flowfile.graph.update_node_settings"
_DELETE = "flowfile.graph.delete_node"
_DISCONNECT = "flowfile.graph.delete_connection"
_PREVIEW = "flowfile.schema.read_node_preview"
_EU = {"filter_input": {"filter_type": "advanced", "advanced_filter": "[region]=='EU'"}}
_US = {"filter_input": {"filter_type": "advanced", "advanced_filter": "[region]=='US'"}}


def _make_flow() -> FlowGraph:
    flow = FlowGraph(
        flow_settings=schemas.FlowSettings(
            flow_id=1, execution_mode="Performance", execution_location="local", path="/tmp/test_staged_step_edits"
        ),
        name="staged_step_edits",
    )
    columns = [("order_id", "Integer"), ("region", "String"), ("amount", "Double")]
    flow.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=1,
            node_id=1,
            raw_data_format=input_schema.RawData(
                columns=[input_schema.MinimalFieldInfo(name=n, data_type=t) for n, t in columns],
                data=[[1, 2, 3], ["EU", "US", "EU"], [10.0, 20.0, 30.0]],
            ),
        )
    )
    flow.get_node(1).get_predicted_schema()
    return flow


def _with_filter(flow: FlowGraph) -> FlowGraph:
    flow.add_filter(input_schema.NodeFilter.model_validate({"flow_id": 1, "node_id": 2, "depending_on_id": 1, **_EU}))
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
    flow.get_node(2).get_predicted_schema()
    return flow


def _session(flow: FlowGraph, surface: str = "agent_staged") -> sessions.AgentSession:
    sess = sessions.AgentSession(
        flow_id=flow.flow_id,
        user_id=1,
        user_prompt="change the flow",
        surface=surface,  # type: ignore[arg-type]
        provider_name="fake",
        snapshot=sessions.capture_graph_snapshot(flow),
        max_steps=30,
    )
    sess.stage = "classify"  # type: ignore[assignment]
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

    async def chat(self, messages: list[Any], tools: list[Any] | None = None, **_: Any) -> ChatResponse:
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


def _call(name: str, args: dict[str, Any], content: str | None = None) -> _Step:
    return _Step(tool_calls=[ToolCall(id="c", name=name, arguments=args)], content=content)


def _classify(op_kind: str) -> _Step:
    return _call(CLASSIFY_INTENT_TOOL_NAME, {"op_kind": op_kind, "rationale": op_kind})


def _add_cycle(node_type: str, upstream: int | None, fill_args: dict[str, Any]) -> list[_Step]:
    steps = [_classify("add"), _call(PICK_NODE_TYPE_TOOL_NAME, {"node_type": node_type, "rationale": "x"})]
    if upstream is not None:
        steps.append(_call(PICK_UPSTREAM_TOOL_NAME, {"upstream_node_ids": [upstream], "rationale": "x"}))
    steps.append(_call(f"{_ADD}{node_type}", fill_args))
    return steps


def _run(sess: sessions.AgentSession, flow: FlowGraph, steps: list[_Step]) -> list[PlannerEvent]:
    async def _drain() -> list[PlannerEvent]:
        return [e async for e in run_planner_session(session=sess, flow=flow, provider=_ScriptedProvider(steps))]

    return asyncio.run(_drain())


def _tool_replies(sess: sessions.AgentSession) -> list[str]:
    return [m.content or "" for m in sess.messages if m.role == "tool"]


@pytest.fixture(autouse=True)
def _reset_stores() -> Iterator[None]:
    sessions.clear_for_tests()
    diff_module.clear_for_tests()
    yield
    sessions.clear_for_tests()
    diff_module.clear_for_tests()


# A run's own staged steps


def test_a_run_changes_the_step_it_staged_and_the_change_holds_it_once_as_an_added_step() -> None:
    flow = _make_flow()
    sess = _session(flow)

    events = _run(
        sess,
        flow,
        [
            *_add_cycle("filter", 1, _EU),
            *_add_cycle("sort", 2, {"sort_input": [{"column": "amount", "how": "desc"}]}),
            _classify("modify"),
            _call(_UPDATE, {"node_id": 2, "settings": _US}),
            _Step(content="Done."),
        ],
    )

    payload = events[-1].payload["diff_payload"]
    assert events[-1].event == "complete"
    assert payload["modifications"] == [] and payload["deletions"] == []
    assert [a["settings"]["node_id"] for a in payload["additions"]] == [2, 3]
    assert payload["additions"][0]["settings"]["filter_input"]["advanced_filter"] == "[region]=='US'"
    assert payload["additions"][0]["insertion_context"]["upstream_node_ids"] == [1]
    assert "the change the person reviews now holds it" in _tool_replies(sess)[-1]


def test_a_change_to_a_staged_step_goes_through_the_checks_of_a_new_step() -> None:
    flow = _make_flow()
    sess = _session(flow)
    broken = {"filter_input": {"filter_type": "advanced", "advanced_filter": "[region] contains 'E'"}}

    events = _run(
        sess,
        flow,
        [
            *_add_cycle("filter", 1, _EU),
            _classify("modify"),
            _call(_UPDATE, {"node_id": 2, "settings": broken}),
            _call(_UPDATE, {"node_id": 2, "settings": _US}),
            _Step(content="Done."),
        ],
    )

    [rejected] = [e for e in events if e.event == "tool_call_rejected"]
    assert rejected.payload["reason"] == "formula_validation"
    assert "contains([email], '@')" in rejected.payload["detail"]
    [added] = events[-1].payload["diff_payload"]["additions"]
    assert added["settings"]["filter_input"]["advanced_filter"] == "[region]=='US'"


def test_a_run_withdraws_the_step_it_staged_and_nothing_is_removed() -> None:
    flow = _make_flow()
    sess = _session(flow)

    events = _run(
        sess,
        flow,
        [
            *_add_cycle("filter", 1, _EU),
            *_add_cycle("sort", 1, {"sort_input": [{"column": "amount", "how": "desc"}]}),
            _classify("delete"),
            _call(_DELETE, {"node_id": 2}),
            _Step(content="Done."),
        ],
    )

    payload = events[-1].payload["diff_payload"]
    assert payload["deletions"] == [] and payload["connections_removed"] == []
    assert [a["node_type"] for a in payload["additions"]] == ["sort"]
    assert sess.staged_node_ids == [3] and sess.withdrawn_node_ids == [2]
    assert "is withdrawn" in _tool_replies(sess)[-1]


def test_a_withdrawn_step_as_the_only_staged_work_leaves_no_change_to_review() -> None:
    flow = _make_flow()
    sess = _session(flow)

    events = _run(
        sess,
        flow,
        [*_add_cycle("filter", 1, _EU), _classify("delete"), _call(_DELETE, {"node_id": 2}), _Step(content="Done.")],
    )

    assert events[-1].event == "complete"
    assert events[-1].payload["diff_payload"] is None and events[-1].payload["op_count"] == 0


def test_a_staged_step_another_staged_step_reads_from_is_not_withdrawn() -> None:
    flow = _make_flow()
    filter_payload = _stage(flow, "filter", {"node_id": 2, **_EU}, upstream=[1])
    sort_payload = _stage(flow, "sort", {"node_id": 3, "sort_input": [{"column": "amount"}]}, upstream=[1])
    sort_payload["insertion_context"]["upstream_node_ids"] = [2]

    result = execute_tool_call(
        flow_id=1,
        tool_name=_DELETE,
        tool_args={"node_id": 2},
        insertion_context=InsertionContext(),
        session_id="edits",
        user_id=1,
        mode="stage",
        flow=flow,
        staged_steps={2: filter_payload, 3: sort_payload},
    )

    assert result.status == "rejected"
    assert "node 3 reads from it" in result.refusal_detail


def test_a_delete_of_a_step_that_is_nowhere_is_refused_in_a_session() -> None:
    flow = _make_flow()

    result = execute_tool_call(
        flow_id=1,
        tool_name=_DELETE,
        tool_args={"node_id": 44},
        insertion_context=InsertionContext(),
        session_id="edits",
        user_id=1,
        mode="stage",
        flow=flow,
        staged_steps={},
    )

    assert result.status == "rejected" and "not on the canvas" in result.refusal_detail


def test_a_staged_step_is_pointed_at_another_step_by_its_depending_on_id() -> None:
    flow = _with_filter(_make_flow())
    payload = _stage(flow, "sort", {"node_id": 3, "sort_input": [{"column": "amount"}]}, upstream=[1])

    result = execute_tool_call(
        flow_id=1,
        tool_name=_UPDATE,
        tool_args={"node_id": 3, "settings": {"depending_on_id": 2, "sort_input": [{"column": "amount"}]}},
        insertion_context=InsertionContext(),
        session_id="edits",
        user_id=1,
        mode="stage",
        flow=flow,
        staged_steps={3: payload},
    )

    assert result.status == "staged" and result.tool_name == f"{_ADD}sort"
    assert result.staged_node_payload["insertion_context"]["upstream_node_ids"] == [2]
    assert result.staged_node_payload["settings"]["pos_x"] == payload["settings"]["pos_x"]
    assert result.extra["restaged_node_id"] == 3


def _stage(flow: FlowGraph, node_type: str, body: dict[str, Any], *, upstream: list[int]) -> dict[str, Any]:
    result = execute_tool_call(
        flow_id=1,
        tool_name=f"{_ADD}{node_type}",
        tool_args={"flow_id": 1, **body},
        insertion_context=InsertionContext(upstream_node_ids=upstream),
        session_id="edits",
        user_id=1,
        mode="stage",
        flow=flow,
    )
    assert result.status == "staged", result.refusal_detail
    return result.staged_node_payload


# A staged Read step's rows


def _staged_read(flow: FlowGraph, path: Path) -> dict[str, Any]:
    received = {"name": path.name, "path": str(path), "file_type": "csv", "table_settings": {"file_type": "csv"}}
    return _stage(flow, "read", {"node_id": 7, "received_file": received}, upstream=[])


def _preview(flow: FlowGraph, payload: dict[str, Any], **kwargs: Any) -> Any:
    return execute_tool_call(
        flow_id=1,
        tool_name=_PREVIEW,
        tool_args={"flow_id": 1, "node_id": 7, "n_rows": 2},
        insertion_context=InsertionContext(),
        session_id="edits",
        user_id=1,
        mode="stage",
        flow=flow,
        staged_samples={7: {}},
        staged_steps={7: payload},
        **kwargs,
    )


def test_a_staged_local_read_step_answers_its_files_first_rows(tmp_path: Path) -> None:
    path = tmp_path / "customers.csv"
    path.write_text("name,country\nAnouk,DEUTSCHLAND\nChen,nl\nFatima,NL\n", encoding="utf-8")
    flow = _make_flow()
    payload = _staged_read(flow, path)

    shown = _preview(flow, payload, send_values=True)

    assert shown.status == "applied" and shown.warnings == []
    assert shown.extra["sample_values"] == {"name": ["Anouk", "Chen"], "country": ["DEUTSCHLAND", "nl"]}
    assert shown.extra["sample_rows"] == 2
    assert flow.get_node(7) is None


def test_a_staged_read_step_answers_no_rows_where_values_may_not_go(tmp_path: Path) -> None:
    path = tmp_path / "customers.csv"
    path.write_text("name,country\nAnouk,DEUTSCHLAND\n", encoding="utf-8")
    flow = _make_flow()
    payload = _staged_read(flow, path)

    values_off = _preview(flow, payload, send_values=False)
    kept_back = _preview(flow, payload, send_values=True, kept_columns=["country"])

    assert values_off.extra == {} and "may not be sent" in values_off.warnings[0]
    assert kept_back.extra == {} and "kept from AI" in kept_back.warnings[0]


def test_a_staged_step_that_is_no_local_read_still_has_no_rows(tmp_path: Path) -> None:
    flow = _make_flow()
    payload = _stage(flow, "filter", {"node_id": 7, **_EU}, upstream=[1])

    shown = _preview(flow, payload, send_values=True)

    assert shown.extra == {} and "No rows are available until it runs" in shown.warnings[0]


def test_the_planner_gives_a_preview_of_a_staged_read_its_rows(tmp_path: Path) -> None:
    path = tmp_path / "customers.csv"
    path.write_text("name,country\nAnouk,DEUTSCHLAND\nChen,nl\n", encoding="utf-8")
    flow = _make_flow()
    sess = _session(flow, "agent_complex")
    sess.send_values = True
    received = {"name": path.name, "path": str(path), "file_type": "csv", "table_settings": {"file_type": "csv"}}

    _run(
        sess,
        flow,
        [
            _call(f"{_ADD}read", {"received_file": received}),
            _call(_PREVIEW, {"node_id": 2}),
            _Step(content="Done."),
        ],
    )

    assert "DEUTSCHLAND" in _tool_replies(sess)[-1]


# How a run ends


def test_a_run_whose_tries_are_used_up_ends_in_a_sentence_and_the_models_explanation() -> None:
    flow = _make_flow()
    sess = _session(flow)
    ghost = {"filter_input": {"filter_type": "basic", "basic_filter": {"field": "ghost", "operator": "==", "value": "x"}}}
    explanation = "There is no ghost column in the orders, so I cannot filter on it."

    events = _run(
        sess,
        flow,
        [*_add_cycle("filter", 1, ghost), _Step(content=explanation), _Step(content=explanation), _Step(content=explanation)],
    )

    [error] = [e for e in events if e.event == "error"]
    said = error.payload["message"]
    assert said.startswith("The assistant stopped: its last step was refused and it sent no corrected one")
    assert "missing columns: ghost" in said and said.endswith(explanation)
    for internal in ("agent_staged", "stage=", "budget", "prose-only"):
        assert internal not in said


def test_three_refused_attempts_end_in_a_sentence_with_the_last_refusal() -> None:
    flow = _make_flow()
    sess = _session(flow)
    ghost = {"filter_input": {"filter_type": "basic", "basic_filter": {"field": "ghost", "operator": "==", "value": "x"}}}

    events = _run(
        sess,
        flow,
        [*_add_cycle("filter", 1, ghost), _call(f"{_ADD}filter", ghost), _call(f"{_ADD}filter", ghost)],
    )

    [error] = [e for e in events if e.event == "error"]
    assert error.payload["message"] == (
        "The assistant stopped: its last 3 attempts at this step were refused (missing columns: ghost)."
    )
    assert "consecutive" not in error.payload["message"] and "step 4" not in error.payload["message"]


# What the change says


def test_the_change_starts_with_the_apps_own_sentence_and_carries_the_checks_warnings(monkeypatch) -> None:
    flow = _make_flow()
    sess = _session(flow)
    seen: list[tuple[int, int]] = []

    def _warn(graph_diff: Any, checked_flow: Any, user_id: int) -> None:
        seen.append((checked_flow.flow_id, user_id))
        graph_diff.warnings.append(diff_module.DiffWarning(kind="note", message="from the checks"))

    monkeypatch.setattr(loop_module.diff_checks, "add_warnings", _warn)

    events = _run(sess, flow, [*_add_cycle("filter", 1, _EU), _Step(content="Kept the EU orders.")])

    complete = events[-1]
    assert seen == [(1, 1)]
    app_line, model_line = complete.payload["rationale"].split("\n", 1)
    assert app_line.startswith("Adds 1 step: Filter") and model_line == "The model's note: Kept the EU orders."
    assert complete.payload["diff_payload"]["warnings"] == [
        {"kind": "note", "message": "from the checks", "node_id": None}
    ]
    assert diff_module.get_diff(complete.payload["diff_id"]).warnings[0].message == "from the checks"


def test_a_step_left_without_an_input_is_named_to_the_model_and_on_the_change() -> None:
    flow = _with_filter(_make_flow())
    sess = _session(flow)

    events = _run(
        sess,
        flow,
        [
            _classify("disconnect"),
            _call(_DISCONNECT, {"from_node_id": 1, "to_node_id": 2}),
            _Step(content="Disconnected the filter."),
        ],
    )

    assert "node 2 now has no input" in _tool_replies(sess)[-1]
    notes = [w for w in events[-1].payload["diff_payload"]["warnings"] if w["node_id"] == 2]
    assert [w["kind"] for w in notes] == ["note"]
    assert "left without an input" in notes[0]["message"] and "Delete it or connect it again" in notes[0]["message"]


def test_a_step_that_is_connected_again_or_deleted_is_not_called_stranded() -> None:
    flow = _with_filter(_make_flow())
    cut = diff_module.StagedConnection(
        connection={
            "input_connection": {"node_id": 2, "connection_class": "input-0"},
            "output_connection": {"node_id": 1, "connection_class": "output-0"},
        }
    )
    base = {"session_id": "s", "flow_id": 1}

    alone = diff_module.GraphDiff(**base, connections_removed=[cut])
    rewired = diff_module.GraphDiff(**base, connections_removed=[cut], connections_added=[cut])
    deleted = diff_module.GraphDiff(
        **base, connections_removed=[cut], deletions=[diff_module.StagedDeletion(delete_node_id=2)]
    )
    source_gone = diff_module.GraphDiff(**base, deletions=[diff_module.StagedDeletion(delete_node_id=1)])

    assert diff_module.stranded_steps(flow, alone) == [2]
    assert diff_module.stranded_steps(flow, rewired) == []
    assert diff_module.stranded_steps(flow, deleted) == []
    assert diff_module.stranded_steps(flow, source_gone) == [2]
    assert diff_module.stranded_steps(flow, diff_module.GraphDiff(**base)) == []


# Defects a review found, one test each


def _sort(column: str = "amount", **more: Any) -> dict[str, Any]:
    return {"sort_input": [{"column": column, "how": "desc"}], **more}


def _apply(flow: FlowGraph, event: PlannerEvent) -> None:
    diff_module.apply_diff(flow, diff_module.get_diff(event.payload["diff_id"]))


def test_with_values_off_the_closing_sentence_holds_no_literal_of_a_canvas_step() -> None:
    flow = _make_flow()
    secret = {"filter_input": {"filter_type": "advanced", "advanced_filter": "[region]=='ZZTOPSECRET'"}}
    flow.add_filter(input_schema.NodeFilter.model_validate({"flow_id": 1, "node_id": 2, "depending_on_id": 1, **secret}))
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
    removes = [_classify("delete"), _call(_DELETE, {"node_id": 2}), _Step(content="Removed the filter.")]
    off, on = _session(flow), _session(flow)
    off.send_values, on.send_values = False, True

    hidden = _run(off, flow, removes)[-1].payload["rationale"]
    shown = _run(on, flow, list(removes))[-1].payload["rationale"]

    assert "ZZTOPSECRET" not in hidden and hidden.startswith("Removes 1 step: Filter data")
    assert "ZZTOPSECRET" in shown


def test_with_values_off_a_live_stop_reason_holds_the_error_as_a_model_may_read_it(monkeypatch) -> None:
    from flowfile_core.ai.agents import live_observation

    async def failing(_flow: Any, node_id: int) -> Any:
        return live_observation.ObservationResult(
            success=False,
            node_id=node_id,
            node_type="filter",
            error_kind="ComputeError",
            error_message='ComputeError: conversion failed for value "ZZTOPSECRET"',
        )

    monkeypatch.setattr(live_observation, "observe_after_apply", failing)
    flow = _make_flow()
    off, on = _session(flow, "agent_live"), _session(flow, "agent_live")
    off.send_values, on.send_values = False, True
    steps = [*_add_cycle("filter", 1, _EU), _call(f"{_ADD}filter", _EU), _call(f"{_ADD}filter", _EU)]

    hidden = _run(off, flow, steps)[-1].payload["message"]
    shown = _run(on, flow, list(steps))[-1].payload["message"]

    assert "failed 3 times in a row" in hidden and "ZZTOPSECRET" not in hidden
    assert "ZZTOPSECRET" in shown


def test_a_staged_step_a_staged_change_points_at_is_not_withdrawn() -> None:
    flow = _with_filter(_make_flow())
    sess = _session(flow)

    events = _run(
        sess,
        flow,
        [
            *_add_cycle("sort", 1, _sort()),
            _classify("modify"),
            _call(_UPDATE, {"node_id": 2, "settings": {"depending_on_id": 3, **_EU}}),
            _classify("delete"),
            _call(_DELETE, {"node_id": 3}),
            _Step(content="Node 2 still reads from it."),
            _Step(content="Node 2 still reads from it."),
            _Step(content="Node 2 still reads from it."),
        ],
    )

    [refused] = [e for e in events if e.event == "tool_call_rejected"]
    assert "node 2 reads from it" in refused.payload["detail"]
    _apply(flow, events[-1])
    assert [n.node_id for n in flow.get_node(2).node_inputs.main_inputs] == [3]


def test_a_canvas_step_pointed_back_drops_its_change_and_frees_the_staged_step() -> None:
    flow = _with_filter(_make_flow())
    sess = _session(flow)

    events = _run(
        sess,
        flow,
        [
            *_add_cycle("sort", 1, _sort()),
            _classify("modify"),
            _call(_UPDATE, {"node_id": 2, "settings": {"depending_on_id": 3, **_EU}}),
            _classify("modify"),
            _call(_UPDATE, {"node_id": 2, "settings": {"depending_on_id": 1, **_EU}}),
            _classify("delete"),
            _call(_DELETE, {"node_id": 3}),
            _Step(content="Never mind the sort."),
            _Step(content="Never mind the sort."),
            _Step(content="Never mind the sort."),
        ],
    )

    assert not [e for e in events if e.event == "tool_call_rejected"]
    assert sess.staged_results == []
    assert not events[-1].payload.get("diff_id")


def test_a_withdrawn_steps_id_is_not_given_to_a_later_step() -> None:
    flow = _make_flow()
    sess = _session(flow)

    events = _run(
        sess,
        flow,
        [
            *_add_cycle("filter", 1, _EU),
            _classify("delete"),
            _call(_DELETE, {"node_id": 2}),
            *_add_cycle("sort", 1, _sort()),
            _Step(content="Done."),
        ],
    )

    [added] = events[-1].payload["diff_payload"]["additions"]
    assert (added["node_type"], added["settings"]["node_id"]) == ("sort", 3)


def test_a_staged_step_pointed_at_one_staged_after_it_can_be_accepted() -> None:
    flow = _make_flow()
    sess = _session(flow)

    events = _run(
        sess,
        flow,
        [
            *_add_cycle("filter", 1, _EU),
            *_add_cycle("sort", 1, _sort()),
            _classify("modify"),
            _call(_UPDATE, {"node_id": 2, "settings": {"depending_on_id": 3, **_EU}}),
            _Step(content="The filter now comes after the sort."),
        ],
    )

    additions = events[-1].payload["diff_payload"]["additions"]
    assert [(a["settings"]["node_id"], a["insertion_context"]["upstream_node_ids"]) for a in additions] == [
        (3, [1]),
        (2, [3]),
    ]
    _apply(flow, events[-1])
    assert [n.node_id for n in flow.get_node(2).node_inputs.main_inputs] == [3]


def test_a_staged_step_is_not_pointed_at_a_step_that_reads_from_it() -> None:
    flow = _make_flow()
    filter_payload = _stage(flow, "filter", {"node_id": 2, **_EU}, upstream=[1])
    sort_payload = _stage(flow, "sort", {"node_id": 3, **_sort()}, upstream=[1])
    sort_payload["insertion_context"]["upstream_node_ids"] = [2]

    result = execute_tool_call(
        flow_id=1,
        tool_name=_UPDATE,
        tool_args={"node_id": 2, "settings": {"depending_on_id": 3, **_EU}},
        insertion_context=InsertionContext(),
        session_id="edits",
        user_id=1,
        mode="stage",
        flow=flow,
        staged_steps={2: filter_payload, 3: sort_payload},
    )

    assert result.status == "rejected" and result.refusal_reason == "would_create_cycle"
    assert "node 3 reads from node 2" in result.refusal_detail


def test_a_formula_with_a_flow_parameter_is_staged_as_it_runs_on_the_canvas() -> None:
    flow = _make_flow()
    flow.flow_settings.parameters = [schemas.FlowParameter(name="rate", default_value="2", type="integer")]
    with_parameter = {"functions": [{"field": {"name": "total"}, "function": "[amount] * ${rate}"}]}
    no_value = {"functions": [{"field": {"name": "total"}, "function": "[amount] * ${missing}"}]}

    staged = execute_tool_call(
        flow_id=1,
        tool_name=f"{_ADD}formula",
        tool_args={"flow_id": 1, "node_id": 5, **with_parameter},
        insertion_context=InsertionContext(upstream_node_ids=[1]),
        session_id="edits",
        user_id=1,
        mode="stage",
        flow=flow,
    )
    unresolved = execute_tool_call(
        flow_id=1,
        tool_name=f"{_ADD}formula",
        tool_args={"flow_id": 1, "node_id": 6, **no_value},
        insertion_context=InsertionContext(upstream_node_ids=[1]),
        session_id="edits",
        user_id=1,
        mode="stage",
        flow=flow,
    )

    assert staged.status == "staged", staged.refusal_detail
    assert "total" in [c["name"] for c in staged.predicted_output_schema]
    assert "diff_warnings" not in staged.staged_node_payload
    assert unresolved.status == "staged", unresolved.refusal_detail


def test_a_changed_step_that_names_no_input_is_still_called_stranded() -> None:
    flow = _with_filter(_make_flow())
    flow.add_sort(input_schema.NodeSort.model_validate({"flow_id": 1, "node_id": 3, "depending_on_id": 2, **_sort()}))
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(2, 3))
    base = {"session_id": "s", "flow_id": 1, "deletions": [diff_module.StagedDeletion(delete_node_id=2)]}

    def changed(new_input: int) -> diff_module.GraphDiff:
        change = diff_module.StagedSettingsUpdate(
            node_id=3,
            node_type="sort",
            old_settings={"depending_on_id": 2},
            new_settings={"depending_on_id": new_input},
        )
        return diff_module.GraphDiff(**base, modifications=[change])

    assert diff_module.stranded_steps(flow, changed(-1)) == [3]
    assert diff_module.stranded_steps(flow, changed(2)) == [3]
    assert diff_module.stranded_steps(flow, changed(1)) == []


def test_a_step_staged_on_a_step_that_was_changed_afterwards_is_checked_again() -> None:
    flow = _make_flow()
    sess = _session(flow)
    makes_total = {"functions": [{"field": {"name": "total"}, "function": "[amount] * 2"}]}
    makes_sum = {"functions": [{"field": {"name": "sum_total"}, "function": "[amount] * 2"}]}
    on_total = {"filter_input": {"filter_type": "advanced", "advanced_filter": "[total] > 5"}}

    events = _run(
        sess,
        flow,
        [
            *_add_cycle("formula", 1, makes_total),
            *_add_cycle("filter", 2, on_total),
            _classify("modify"),
            _call(_UPDATE, {"node_id": 2, "settings": makes_sum}),
            _Step(content="Renamed the column."),
        ],
    )

    payload = events[-1].payload["diff_payload"]
    assert "node 3 reads from it" in _tool_replies(sess)[-1]
    [warning] = [w for w in payload["warnings"] if w["node_id"] == 3]
    assert warning["kind"] == "will_fail" and "total" in warning["message"]
    assert "restaged_node_ids" not in payload
    reader = payload["additions"][1]
    assert "total" not in [c["name"] for c in reader["predicted_output_schema"] or []]


def test_a_stranded_step_is_named_as_the_canvas_names_it() -> None:
    flow = _with_filter(_make_flow())
    cut = diff_module.StagedConnection(
        connection={
            "input_connection": {"node_id": 2, "connection_class": "input-0"},
            "output_connection": {"node_id": 1, "connection_class": "output-0"},
        }
    )

    [warning] = diff_module.stranded_warnings(
        flow, diff_module.GraphDiff(session_id="s", flow_id=1, connections_removed=[cut])
    )

    assert warning.message.startswith("Step 2 (Filter data) is left without an input")


def test_the_closing_sentence_quotes_the_refusal_of_the_step_that_ended_the_run() -> None:
    flow = _make_flow()
    sess = _session(flow)
    bad_formula = {"filter_input": {"filter_type": "advanced", "advanced_filter": "[region] contains 'E'"}}
    loops = _call(f"{_ADD}filter", {"node_id": 1, **_EU})

    events = _run(
        sess,
        flow,
        [
            *_add_cycle("filter", 1, bad_formula),
            _call(f"{_ADD}filter", _EU),
            *_add_cycle("filter", 1, {"node_id": 1, **_EU}),
            loops,
            loops,
        ],
    )

    assert [e.payload["reason"] for e in events if e.event == "tool_call_rejected"] == [
        "formula_validation",
        "self_loop_prevented",
        "self_loop_prevented",
        "self_loop_prevented",
    ]
    stopped = events[-1].payload["stopped_reason"]
    assert stopped.startswith("its last 3 attempts at this step were refused (")
    assert "self-loop" in stopped and "contains" not in stopped and "formula" not in stopped.lower()


# What the prompts say


@pytest.mark.parametrize(
    ("prompt", "phrases"),
    [
        (
            "planner",
            [
                "Order does not survive a join, so sort last",
                "make the lookup side unique on its key, and say so",
                '"Per month" means year and month together',
                "Count rows, not the group column, when blanks should count",
                "A previous-period comparison crosses years, and missing periods must be filled or mentioned",
                "Look at sample values before deciding whether a percentage is 0-1 or 0-100",
                "literal=True",
                "trim before splitting",
                '"Write data"',
                'A check that something "is already so" looks at the last step of the branch',
                "plan again instead of finishing with a note saying so",
            ],
        ),
        ("stage_plan", ["sort last", "unique", "year and month together", "Write data"]),
        ("stage_fill_settings", ["count rows, not the column you group", "literal=True", "0.05", "crosses years"]),
        ("stage_classify", ["Plan\nagain", "LAST step of\nthat branch"]),
        ("stage_verify_completion", ["A step that does not do what was asked is a missing step"]),
    ],
)
def test_the_prompts_hold_the_rules_for_getting_the_numbers_right(prompt: str, phrases: list[str]) -> None:
    text = (Path(loop_module.__file__).parents[2] / "prompts" / f"{prompt}.md").read_text(encoding="utf-8")

    for phrase in phrases:
        assert phrase in text, phrase
