"""A run may read, change and withdraw the steps it staged itself, ends in words a person can read, and puts what the
person should know on the change it offers. The planner loop and the executor are real; the model is scripted."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from flowfile_core.ai import diff as diff_module
from flowfile_core.ai import diff_checks, sessions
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
    assert "a run will leave it and the steps after it out" in notes[0]["message"]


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


def test_a_step_staged_with_a_warning_gets_the_words_that_fit_the_step_above_it_as_it_is_now() -> None:
    flow = _make_flow()
    text = {"old_name": "amount", "new_name": "amt", "data_type": "String", "data_type_change": True}
    gone = {**text, "keep": False}
    total = {
        "groupby_input": {"agg_cols": [{"old_name": "region", "agg": "groupby"}, {"old_name": "amt", "agg": "sum"}]}
    }
    change = {"node_id": 2, "settings": {"select_input": [{"old_name": "region"}, gone]}}

    events = _run(
        _session(flow),
        flow,
        [
            *_add_cycle("select", 1, {"select_input": [{"old_name": "region"}, text]}),
            *_add_cycle("group_by", 2, total),
            _classify("modify"),
            _call(_UPDATE, change),
            _Step(content="Dropped the column."),
        ],
    )

    [warning] = [w for w in events[-1].payload["diff_payload"]["warnings"] if w["node_id"] == 3]
    assert warning["kind"] == "will_fail" and "amt" in warning["message"] and "`sum`" not in warning["message"]


def test_a_step_staged_with_a_warning_loses_it_once_the_columns_above_it_are_not_known() -> None:
    flow = _make_flow()
    amount = {"old_name": "amount", "new_name": "amt", "data_type_change": True}
    as_text = {"select_input": [{"old_name": "region"}, {**amount, "data_type": "String"}]}
    as_number = {"select_input": [{"old_name": "region"}, {**amount, "data_type": "Float64"}]}
    total = {
        "groupby_input": {"agg_cols": [{"old_name": "region", "agg": "groupby"}, {"old_name": "amt", "agg": "sum"}]}
    }
    code = {"polars_code_input": {"polars_code": "output_df = input_df.with_columns(pl.lit(1).alias('fresh'))"}}

    events = _run(
        _session(flow),
        flow,
        [
            *_add_cycle("select", 1, as_text),
            *_add_cycle("group_by", 2, total),
            *_add_cycle("polars_code", 1, code),
            _classify("modify"),
            _call(_UPDATE, {"node_id": 2, "settings": {"depending_on_id": 4, **as_number}}),
            _Step(content="Read the numbers from the code step."),
        ],
    )

    change = events[-1].payload["diff_payload"]
    assert [a["node_type"] for a in change["additions"]] == ["polars_code", "select", "group_by"]
    assert [w for w in change["warnings"] if w["kind"] == "will_fail"] == []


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

_PROMPTS = Path(loop_module.__file__).parents[2] / "prompts"


def _prompt(name: str) -> str:
    """The prompt file ``name`` as one line of words, so a pin does not depend on where a line breaks."""
    return " ".join((_PROMPTS / f"{name}.md").read_text(encoding="utf-8").split())


@pytest.mark.parametrize(
    ("prompt", "phrases"),
    [
        ("planner", ["plan again instead of finishing with a note saying so"]),
        ("stage_plan", ["you'll add a Write data step yourself"]),
        (
            "stage_fill_settings",
            [
                "skips its missing values",
                "may be written as ``0.05`` or as ``5``",
                "A month number is the same in every year",
                "Which of the two the person means is theirs to say",
            ],
        ),
        ("stage_classify", ["Plan again: pick ``add`` for the step that is missing"]),
        (
            "stage_verify_completion",
            [
                "A step that does not do what was asked is a missing step",
                "the request asked for an order and the ``sort`` sits before a ``join``",
            ],
        ),
        (
            "base",
            [
                "The palette calls it **Write data**",
                "``catalog_writer`` — writes a table in the data catalog",
                "an agent may stage one ``catalog_writer`` that makes a new table",
                "Appending to, replacing or updating a table that exists stays the user's to add",
            ],
        ),
    ],
)
def test_the_prompts_keep_what_they_say_of_steps_that_fall_short_of_counts_and_of_writers(
    prompt: str, phrases: list[str]
) -> None:
    text = _prompt(prompt)

    for phrase in phrases:
        assert phrase in text, phrase


_TAKEN_OUT = (
    '"per month" means',
    "is divided by 100 before",
    "must hold each key once",
    'one table" means',
)
"""The sentences that said what a person's words mean, as the quick path had them."""

_TAKEN_OUT_OF_THE_QUICK_PATH = (
    *_TAKEN_OUT,
    "that is the meaning",
    "beside the old one is no rename",
    "does not total or group",
    "changes no value",
    'says "per month" and no more',
    "continue from the last step that holds what the request needs",
)
"""The same with the opinions no test request needed when each was measured against a real model."""

_TAKEN_OUT_OF_THE_PLANNER = (
    *_TAKEN_OUT,
    "year and month together",
    "make the lookup side unique",
    "crosses years",
    "0-1 or 0-100",
    "/ 100",
    "must be filled or mentioned",
    "the one the person looks at",
    "the one they look at",
    "row-count aggregation",
    "the rows must be in the right order before",
    "a sort sits before the last",
    "discount_pct",
    "`unique` on the key before the join",
    "last step of that branch",
    "the step they name or have selected",
)
"""The same for the planner's prompts, with what the reviews took out after them: a guess at which step the person
looks at, an aggregation the Group by step does not have, a sort every previous-row comparison was told to need, a
sort before a join read as a fault whatever was asked, and the column name of the test data. The last three are of
opinions no test request needed when each was measured against a real model: one row per key as the way to join, and
which step a complaint about the result is about."""

_PLANNER_PROMPTS = (
    "planner",
    "stage_plan",
    "stage_classify",
    "stage_pick_type",
    "stage_pick_upstream",
    "stage_fill_settings",
    "stage_fill_settings_live",
    "stage_verify_completion",
    "base",
)


@pytest.mark.parametrize("prompt", _PLANNER_PROMPTS)
def test_sentences_taken_out_of_the_planners_prompts_do_not_come_back_word_for_word(prompt: str) -> None:
    """Checks that the phrases of :data:`_TAKEN_OUT_OF_THE_PLANNER` are not in these prompt files, and nothing more. It
    is a match on text: it cannot tell a new sentence that decides a meaning from one that states a fact, so a reworded
    rule passes it."""
    text = _prompt(prompt).lower()

    for phrase in _TAKEN_OUT_OF_THE_PLANNER:
        assert phrase not in text, phrase


def test_sentences_taken_out_of_the_planners_prompts_are_in_no_tool_description() -> None:
    from flowfile_core.ai.tools.registry import build_tool_catalog

    said = " ".join(f"{tool.description} {tool.long_description}" for tool in build_tool_catalog()).lower()

    for phrase in _TAKEN_OUT_OF_THE_PLANNER:
        assert phrase not in said, phrase


def test_sentences_taken_out_of_the_quick_path_do_not_come_back_word_for_word() -> None:
    """Checks that the phrases of :data:`_TAKEN_OUT_OF_THE_QUICK_PATH` are not in the quick path's prompt file, and
    nothing more: a reworded rule passes it."""
    text = _prompt("agent_one_call").lower()

    for phrase in _TAKEN_OUT_OF_THE_QUICK_PATH:
        assert phrase not in text, phrase


def test_the_data_question_holds_none_of_the_four_sentences_of_the_quick_path() -> None:
    """None of them was ever in ``assistant_ask.md``: this stops one from being copied there word for word. What that
    file itself once said of "per month" is checked in ``tests/assistant/test_chat_section.py``."""
    text = _prompt("assistant_ask").lower()

    for phrase in _TAKEN_OUT:
        assert phrase not in text, phrase


# What is sent only with the step it is about

_COUNTS = "A count of a column skips its missing values"
_RATES = "may be written as ``0.05`` or as ``5``"
_MONTHS = "A month number is the same in every year"


def _fill_prompt(node_type: str | None) -> str:
    from flowfile_core.ai.context.builder import assemble_system_prompt

    return " ".join(assemble_system_prompt("agent_staged", stage="fill_settings", picked_node_type=node_type).split())


@pytest.mark.parametrize(
    ("node_type", "sent"),
    [
        ("group_by", {_COUNTS, _MONTHS}),
        ("pivot", {_COUNTS, _MONTHS}),
        ("window_functions", {_COUNTS, _MONTHS}),
        ("formula", {_RATES, _MONTHS}),
        ("polars_code", {_COUNTS, _RATES, _MONTHS}),
        ("sql_query", {_COUNTS, _RATES, _MONTHS}),
        ("filter", {_RATES, _MONTHS}),
        ("gate", {_RATES, _MONTHS}),
        ("sort", {_MONTHS}),
        ("join", {_MONTHS}),
        ("unique", {_MONTHS}),
        ("select", set()),
        ("union", set()),
        (None, {_COUNTS, _RATES, _MONTHS}),
    ],
)
def test_the_fill_stage_gets_how_a_step_behaves_only_for_the_step_it_fills(node_type, sent) -> None:
    text = _fill_prompt(node_type)

    for part in (_COUNTS, _RATES, _MONTHS):
        assert (part in text) == (part in sent), (node_type, part)
    assert "Missing values:" in text and "Refusal:" in text
    assert "<!--" not in text and "for:" not in text.partition("## Node settings reference")[0]


def test_a_part_marked_for_a_step_leaves_no_gap_where_it_was() -> None:
    from flowfile_core.ai.context.builder import _for_call, _load_prompt

    marked = "a\n\n<!-- for: sort, join -->\nb\n\n<!-- for: join -->\nc\n\n<!-- end -->\nd\n"

    assert _for_call(marked, "sort") == "a\n\nb\n\nd\n"
    assert _for_call(marked, "join") == "a\n\nb\n\nc\n\nd\n"
    assert _for_call(marked, "filter") == "a\n\nd\n"
    assert _for_call(marked, None) == "a\n\nb\n\nc\n\nd\n"
    assert "\n\n\n" not in _load_prompt("stage_fill_settings", "sort")
    assert _load_prompt("stage_plan", "sort") == _load_prompt("stage_plan")


def test_a_part_marked_as_not_for_a_stage_is_left_out_there_and_sent_when_no_stage_is_known() -> None:
    from flowfile_core.ai.context.builder import _for_call

    marked = "a\n\n<!-- not at: fill_settings, pick_upstream -->\nb\n\n<!-- for: join -->\nc\n\n<!-- end -->\nd\n"

    assert _for_call(marked, None, "fill_settings") == "a\n\nc\n\nd\n"
    assert _for_call(marked, "sort", "pick_upstream") == "a\n\nd\n"
    assert _for_call(marked, None, "plan") == "a\n\nb\n\nc\n\nd\n"
    assert _for_call(marked, None, None) == "a\n\nb\n\nc\n\nd\n"


def test_every_step_a_part_of_a_prompt_is_marked_for_is_a_step_there_is() -> None:
    import re
    from typing import get_args

    from flowfile_core.schemas.schemas import NODE_TYPE_TO_SETTINGS_CLASS

    marks = re.findall(r"<!-- for: (.*?) -->", (_PROMPTS / "stage_fill_settings.md").read_text(encoding="utf-8"))
    named = {step.strip() for mark in marks for step in mark.split(",")}

    assert len(marks) == 3 and named <= set(NODE_TYPE_TO_SETTINGS_CLASS), named - set(NODE_TYPE_TO_SETTINGS_CLASS)
    [stages] = re.findall(r"<!-- not at: (.*?) -->", (_PROMPTS / "base.md").read_text(encoding="utf-8"))
    assert {stage.strip() for stage in stages.split(",")} <= set(get_args(sessions.PlannerStage))


_WRITERS = "# Authorization — writer nodes"
_CODE_NODES = "# Authorization — code nodes"


@pytest.mark.parametrize(
    ("stage", "sent"),
    [
        ("plan", True),
        ("classify", True),
        ("pick_type", True),
        ("single_stage_op", True),
        ("verify_completion", True),
        ("pick_upstream", False),
        ("fill_settings", False),
    ],
)
def test_what_an_agent_may_stage_goes_to_the_stages_that_choose_a_step_and_not_to_the_two_that_fill_one_in(
    stage: str, sent: bool
) -> None:
    from flowfile_core.ai.context.builder import assemble_system_prompt

    for surface in ("agent_staged", "agent_live"):
        text = assemble_system_prompt(surface, stage=stage, picked_node_type="sort")  # type: ignore[arg-type]
        assert (_WRITERS in text) == sent and (_CODE_NODES in text) == sent, (surface, stage)
        assert "# Where to attach new nodes" in text and "# Your contract" in text and "<!--" not in text


@pytest.mark.parametrize("surface", ["agent_complex", "explain", "cmd_k", "agent_staged"])
def test_what_an_agent_may_stage_goes_to_every_call_that_has_no_stage(surface: str) -> None:
    from flowfile_core.ai.context.builder import assemble_system_prompt

    text = " ".join(assemble_system_prompt(surface).split())  # type: ignore[arg-type]

    assert _WRITERS in text and _CODE_NODES in text and "Just stage it standalone." in text


def _with_code(flow: FlowGraph) -> FlowGraph:
    code = {"polars_code": "output_df = input_df"}
    flow.add_polars_code(
        input_schema.NodePolarsCode.model_validate(
            {"flow_id": 1, "node_id": 2, "depending_on_ids": [1], "polars_code_input": code}
        )
    )
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
    return flow


def _system_at_modify(flow: FlowGraph) -> str:
    from flowfile_core.ai.agents.planner.messages import _build_initial_messages, _refresh_system_prompt_for_stage

    sess = _session(flow)
    sess.messages = _build_initial_messages(flow, sess)
    sess.stage = "single_stage_op"  # type: ignore[assignment]
    sess.picked_op_kind = "modify"  # type: ignore[assignment]
    _refresh_system_prompt_for_stage(sess, flow)
    return sess.messages[0].content


def test_how_polars_code_behaves_goes_with_the_polars_code_step_and_nowhere_else() -> None:
    from flowfile_core.ai.context.builder import assemble_system_prompt
    from flowfile_core.ai.tools.node_docs import POLARS_CODE_FACTS

    for said in (
        "literal=True",
        "leading space",
        ".shift(1)",
        "a period with no rows is not there",
        "the row before March is January when February has none",
    ):
        assert said in POLARS_CODE_FACTS
    for prompt in _PLANNER_PROMPTS:
        assert "replace_all" not in _prompt(prompt) and "previous-row" not in _prompt(prompt), prompt

    steps = ("polars_code", "sort")
    fill = {t: assemble_system_prompt("agent_staged", stage="fill_settings", picked_node_type=t) for t in steps}
    assert fill["polars_code"].count(POLARS_CODE_FACTS) == 1 and POLARS_CODE_FACTS not in fill["sort"]
    assert assemble_system_prompt("agent_complex").count(POLARS_CODE_FACTS) == 1
    assert assemble_system_prompt("agent_complex", code_reference=True).count(POLARS_CODE_FACTS) == 1


def test_a_change_to_a_polars_code_step_on_the_canvas_gets_how_such_code_behaves() -> None:
    from flowfile_core.ai.tools.node_docs import POLARS_CODE_FACTS

    assert POLARS_CODE_FACTS in _system_at_modify(_with_code(_make_flow()))
    assert POLARS_CODE_FACTS not in _system_at_modify(_with_filter(_make_flow()))


def _staged(node_type: str, settings: dict[str, Any]) -> diff_module.StagedToolEntry:
    payload = {"node_type": node_type, "settings": {"node_id": 5, **settings}}
    return diff_module.StagedToolEntry(tool_name=f"{_ADD}{node_type}", staged_node_payload=payload)


def _system_at_modify_after_staging(entry: diff_module.StagedToolEntry) -> str:
    from flowfile_core.ai.agents.planner.messages import _build_initial_messages, _refresh_system_prompt_for_stage

    flow = _make_flow()
    sess = _session(flow)
    sess.messages = _build_initial_messages(flow, sess)
    sess.staged_results = [entry]
    sess.stage = "single_stage_op"  # type: ignore[assignment]
    sess.picked_op_kind = "modify"  # type: ignore[assignment]
    _refresh_system_prompt_for_stage(sess, flow)
    return sess.messages[0].content


def test_a_change_to_a_step_the_run_staged_itself_gets_what_a_change_to_a_canvas_step_gets() -> None:
    from flowfile_core.ai.context.builder import _FORMULA_REFERENCE_HEADER
    from flowfile_core.ai.tools.node_docs import POLARS_CODE_FACTS

    code = _system_at_modify_after_staging(_staged("polars_code", {"polars_code_input": {"polars_code": "x"}}))
    assert POLARS_CODE_FACTS in code and _FORMULA_REFERENCE_HEADER not in code
    formula = _system_at_modify_after_staging(_staged("formula", {}))
    assert _FORMULA_REFERENCE_HEADER in formula and POLARS_CODE_FACTS not in formula
    advanced = _staged("filter", {"filter_input": {"mode": "advanced", "advanced_filter": "[a] > 1"}})
    assert _FORMULA_REFERENCE_HEADER in _system_at_modify_after_staging(advanced)
    basic = _system_at_modify_after_staging(_staged("filter", {"filter_input": {"mode": "basic"}}))
    assert _FORMULA_REFERENCE_HEADER not in basic and POLARS_CODE_FACTS not in basic
    assert _FORMULA_REFERENCE_HEADER not in _system_at_modify_after_staging(_staged("sort", {}))


def test_a_previous_row_in_sql_is_said_with_the_sql_step_and_the_window_step_is_not_paired_with_a_sort() -> None:
    from flowfile_core.ai.tools.node_docs import NODE_LONG_DESCRIPTIONS

    sql = NODE_LONG_DESCRIPTIONS["sql_query"]
    assert "``LAG(x) OVER (ORDER BY d)`` takes the row before by its own ORDER BY, whatever it holds" in sql
    assert "the row before March is January when February has none" in sql
    window = NODE_LONG_DESCRIPTIONS["window_functions"]
    assert "Often paired downstream of 'filter' and upstream of 'select'." in window and "'sort'/'filter'" not in window


def test_a_count_and_a_previous_row_behave_in_sql_and_in_code_as_the_prompts_say() -> None:
    import datetime

    import polars as pl

    frame = pl.DataFrame({"g": ["a", "a", None, None], "v": [1, None, 3, 4]})
    counted = frame.group_by("g", maintain_order=True).agg(pl.col("g").count().alias("n"), pl.len().alias("rows"))
    assert counted.to_dict(as_series=False) == {"g": ["a", None], "n": [2, 0], "rows": [2, 2]}
    in_sql = pl.SQLContext(input_1=frame.lazy()).execute(
        "SELECT g, COUNT(g) AS n, COUNT(*) AS every FROM input_1 GROUP BY g ORDER BY g NULLS LAST"
    )
    assert in_sql.collect().to_dict(as_series=False) == {"g": ["a", None], "n": [2, 0], "every": [2, 2]}

    months = [datetime.date(2026, month, 1) for month in (1, 3, 4)]
    rows = pl.DataFrame({"month": months, "v": [10, 30, 40]})
    lagged = pl.SQLContext(input_1=rows.lazy()).execute(
        "SELECT month, LAG(v) OVER (ORDER BY month) AS before FROM input_1"
    )
    assert lagged.collect()["before"].to_list() == [None, 10, 30]
    assert rows.sort("month").with_columns(pl.col("v").shift(1).alias("before"))["before"].to_list() == [None, 10, 30]


def test_the_window_step_says_it_orders_its_rows_itself_and_has_no_previous_row() -> None:
    from typing import get_args

    from flowfile_core.ai.tools.node_docs import NODE_LONG_DESCRIPTIONS
    from flowfile_core.schemas.transform_schema import WindowFunctionName

    said = NODE_LONG_DESCRIPTIONS["window_functions"]

    assert "puts the rows in order itself, by its order_by: add no 'sort' step" in said
    assert "It has no previous-row function" in said
    assert not [name for name in get_args(WindowFunctionName) if "lag" in name or "shift" in name]


def test_a_refused_file_writer_does_not_offer_a_catalog_table_nobody_asked_for() -> None:
    refused = execute_tool_call(
        flow_id=1,
        tool_name=f"{_ADD}output",
        tool_args={"flow_id": 1, "node_id": 9},
        insertion_context=InsertionContext(upstream_node_ids=[1]),
        session_id="s",
        user_id=1,
        mode="stage",
        flow=_make_flow(),
    )

    assert refused.status == "rejected" and refused.refusal_reason == "writer_blocked"
    said = refused.refusal_detail
    assert "Only when the person asked for a catalog table, catalog_writer can save a new one." in said
    assert "A result can be saved" not in said and '"Write data"' in said


# Where a new catalog table may go

_SCHEMA = "General.default"


def _saving(flow: FlowGraph, surface: str = "agent_staged", **more: Any) -> sessions.AgentSession:
    sess = _session(flow, surface)
    sess.catalog_schemas = [_SCHEMA]
    for name, value in more.items():
        setattr(sess, name, value)
    return sess


def test_the_opening_message_of_a_run_names_no_schema_to_write_to() -> None:
    from flowfile_core.ai.agents.planner.messages import _build_initial_messages
    from flowfile_core.ai.context import catalog_targets

    flow = _make_flow()
    for surface in ("agent_staged", "agent_complex"):
        opening = _build_initial_messages(flow, _saving(flow, surface))[1].content
        assert catalog_targets.HEADING not in opening and _SCHEMA not in opening, surface
        nowhere = _saving(flow, surface, catalog_schemas=[], no_catalog_schema=catalog_targets.NO_SCHEMA)
        assert catalog_targets.NO_SCHEMA not in _build_initial_messages(flow, nowhere)[1].content, surface


def test_the_stage_that_fills_a_catalog_writer_is_told_where_it_may_write_and_no_other_stage() -> None:
    from flowfile_core.ai.agents.planner.messages import _build_fill_settings_user_message
    from flowfile_core.ai.context import catalog_targets

    flow = _make_flow()
    picked = {"picked_node_type": "catalog_writer", "picked_upstream_ids": [1]}
    writer = _build_fill_settings_user_message(_saving(flow, **picked), flow)
    other = _build_fill_settings_user_message(_saving(flow, picked_node_type="sort", picked_upstream_ids=[1]), flow)
    nowhere = _saving(flow, **picked, catalog_schemas=[], no_catalog_schema=catalog_targets.NO_SCHEMA)

    assert catalog_targets.HEADING in writer and f"- `{_SCHEMA}`" in writer and catalog_targets.FOR_THE_STAGES in writer
    assert catalog_targets.HEADING not in other and _SCHEMA not in other
    told = _build_fill_settings_user_message(nowhere, flow)
    assert f"{catalog_targets.NO_SCHEMA_HEADING}\n{catalog_targets.NO_SCHEMA}" in told
    assert catalog_targets.HEADING not in told


def test_single_shot_is_told_where_it_may_write_with_the_catalog_writers_own_replies_once() -> None:
    from flowfile_core.ai.context import catalog_targets
    from flowfile_core.ai.tools.step_menu import DESCRIBE_STEP

    flow = _make_flow()
    sess = _saving(flow, "agent_complex")
    asks = [
        _call(DESCRIBE_STEP, {"node_type": "unique"}),
        _call(DESCRIBE_STEP, {"node_type": "catalog_writer"}),
        _call(DESCRIBE_STEP, {"node_type": "catalog_writer"}),
    ]

    _run(sess, flow, [*asks, _Step(content="Nothing staged.")])
    unique, first, second = _tool_replies(sess)

    assert catalog_targets.HEADING not in unique
    assert "### catalog_writer" in first and catalog_targets.HEADING in first and f"- `{_SCHEMA}`" in first
    assert catalog_targets.FOR_THE_STAGES in first
    assert second == (
        "status: applied | The settings of `catalog_writer` are in this conversation already, under "
        "`### catalog_writer`."
    )
    assert catalog_targets.HEADING not in second


def test_single_shot_is_told_where_it_may_write_with_a_refused_catalog_writer_placed_from_the_menu_once() -> None:
    from flowfile_core.ai.context import catalog_targets
    from flowfile_core.ai.tools.step_menu import PLACE_STEP

    flow = _make_flow()
    sess = _saving(flow, "agent_complex")
    written = {"table_name": "t", "namespace_full_name": "no.such", "write_mode": "error"}
    place = {"node_type": "catalog_writer", "upstream_node_ids": [1], "settings": {"catalog_write_settings": written}}

    _run(sess, flow, [_call(PLACE_STEP, place), _call(PLACE_STEP, place), _Step(content="Nothing staged.")])
    first, second = _tool_replies(sess)

    assert "status: rejected" in first and "status: rejected" in second
    assert catalog_targets.HEADING in first and catalog_targets.FOR_THE_STAGES in first
    assert catalog_targets.HEADING not in second and f"`{_SCHEMA}`" in second


def test_a_refused_catalog_writer_is_told_where_it_may_write_and_a_staged_step_is_not() -> None:
    from flowfile_core.ai.agents.planner.messages import catalog_write_help
    from flowfile_core.ai.context import catalog_targets
    from flowfile_core.ai.providers.base import Message
    from flowfile_core.ai.tools.executor import ToolExecutionResult
    from flowfile_core.ai.tools.step_menu import DESCRIBE_STEP

    def reply(name: str, status: str, **arguments: Any) -> str | None:
        call = ToolCall(id="c", name=name, arguments=arguments)
        return loop_module._step_of(call, ToolExecutionResult(status=status, tool_name=name))  # type: ignore[arg-type]

    assert reply(f"{_ADD}catalog_writer", "rejected") == "catalog_writer"
    assert reply(f"{_ADD}catalog_writer", "staged") is None
    assert reply(DESCRIBE_STEP, "applied", node_type="add_catalog_writer") == "catalog_writer"
    assert reply(DESCRIBE_STEP, "rejected", node_type="nothing") is None
    assert reply(_UPDATE, "rejected") is None

    sess = _saving(_make_flow(), "agent_complex")
    note = catalog_write_help(sess, "catalog_writer")
    assert note.startswith(catalog_targets.HEADING) and catalog_write_help(sess, "sort") == ""
    sess.messages.append(Message(role="tool", tool_call_id="c", name="x", content=f"refused\n{note}"))
    assert catalog_write_help(sess, "catalog_writer") == ""
    hub = catalog_targets.KEPT_ON_A_HUB
    nowhere = _saving(_make_flow(), "agent_complex", catalog_schemas=[], no_catalog_schema=hub)
    assert catalog_write_help(nowhere, "catalog_writer") == f"{catalog_targets.NO_SCHEMA_HEADING}\n{hub}"


def test_why_nothing_can_be_saved_stands_under_a_heading_of_its_own() -> None:
    from flowfile_core.ai.context import catalog_targets

    assert catalog_targets.NO_SCHEMA_HEADING != catalog_targets.HEADING
    assert catalog_targets.none_listed(None) == "" and catalog_targets.none_listed("") == ""


# What a staged change of a canvas step means for the steps below it


def _text_amounts(*below: tuple[str, dict[str, Any]]) -> FlowGraph:
    """Amounts read as text (1), a Select over them (2), and a chain of ``below`` from 3 on."""
    flow = FlowGraph(
        flow_settings=schemas.FlowSettings(flow_id=1, execution_location="local", path="/tmp/test_text_amounts"),
        name="text_amounts",
    )
    columns = [input_schema.MinimalFieldInfo(name=n, data_type="String") for n in ("region", "amt")]
    raw = input_schema.RawData(columns=columns, data=[["EU", "US"], ["1", "2"]])
    flow.add_manual_input(input_schema.NodeManualInput(flow_id=1, node_id=1, raw_data_format=raw))
    for node_id, (node_type, body) in enumerate([("select", _select()), *below], start=2):
        settings = schemas.get_settings_class_for_node_type(node_type).model_validate(
            {"flow_id": 1, "node_id": node_id, "depending_on_id": node_id - 1, **body}
        )
        getattr(flow, f"add_{node_type}")(settings)
        add_connection(flow, input_schema.NodeConnection.create_from_simple_input(node_id - 1, node_id))
        flow.get_node(node_id).get_predicted_schema()
    return flow


def _select(new_name: str = "amt", data_type: str = "String") -> dict[str, Any]:
    amount = {"old_name": "amt", "new_name": new_name, "data_type": data_type}
    return {"select_input": [{"old_name": "region"}, {**amount, "data_type_change": data_type != "String"}]}


def _change_select(**how: str) -> list[_Step]:
    return [_classify("modify"), _call(_UPDATE, {"node_id": 2, "settings": {"depending_on_id": 1, **_select(**how)}})]


_TOTAL = {"groupby_input": {"agg_cols": [{"old_name": "region", "agg": "groupby"}, {"old_name": "amt", "agg": "sum"}]}}
_RUNNING = {
    "window_input": {
        "partition_by": ["region"],
        "order_by": [{"column": "amt", "how": "asc"}],
        "window_functions": [{"column": "amt", "function": "sum", "new_column_name": "running"}],
    }
}


@pytest.mark.parametrize(("node_type", "body"), [("group_by", _TOTAL), ("window_functions", _RUNNING)])
@pytest.mark.parametrize("below", [(), (("sort", _sort("region")),)], ids=["on it", "a step below it"])
def test_a_step_that_fits_a_columns_staged_new_type_is_not_refused(node_type, body, below) -> None:
    flow = _text_amounts(*below)
    last = 2 + len(below)

    steps = [*_change_select(data_type="Float64"), *_add_cycle(node_type, last, body), _Step(content="Done.")]
    events = _run(_session(flow), flow, steps)

    assert [e.payload["detail"] for e in events if e.event == "tool_call_rejected"] == []
    change = events[-1].payload["diff_payload"]
    assert [a["node_type"] for a in change["additions"]] == [node_type]
    assert len(change["modifications"]) == 1 and change["warnings"] == []


def test_a_reverted_change_no_longer_counts_for_the_steps_after_it() -> None:
    flow = _text_amounts()
    current = flow.get_node(2).setting_input.model_dump(mode="json")
    revert = [_classify("modify"), _call(_UPDATE, {"node_id": 2, "settings": current})]

    steps = [*_change_select(data_type="Float64"), *revert, *_add_cycle("group_by", 2, _TOTAL)]
    events = _run(_session(flow), flow, [*steps, *[_Step(content="It is text.")] * 3])

    [refused] = [e for e in events if e.event == "tool_call_rejected"]
    assert "`sum` operation not supported for dtype `str`" in refused.payload["detail"]


def test_a_step_on_a_changed_step_whose_new_columns_are_not_known_is_not_judged_by_the_old_ones() -> None:
    flow = _with_code(_make_flow())
    code = {"polars_code": "output_df = input_df.with_columns(pl.lit(1).alias('fresh'))"}
    change = {"depending_on_ids": [1], "polars_code_input": code}

    steps = [_classify("modify"), _call(_UPDATE, {"node_id": 2, "settings": change}), *_add_cycle("sort", 2, _sort("fresh"))]
    events = _run(_session(flow), flow, [*steps, _Step(content="Done.")])

    assert [e.payload["detail"] for e in events if e.event == "tool_call_rejected"] == []
    assert [a["node_type"] for a in events[-1].payload["diff_payload"]["additions"]] == ["sort"]


def test_a_staged_change_that_breaks_a_step_below_it_warns_on_the_change() -> None:
    flow = _text_amounts(("sort", _sort("amt")), ("sort", _sort("region")))

    events = _run(_session(flow), flow, [*_change_select(new_name="revenue"), _Step(content="Renamed.")])

    [warning] = events[-1].payload["diff_payload"]["warnings"]
    assert (warning["kind"], warning["node_id"]) == ("will_fail", 3)
    assert warning["message"].startswith("The step Sort") and "will fail after this change" in warning["message"]


def test_a_staged_change_that_breaks_nothing_or_what_was_broken_says_nothing() -> None:
    fine = _text_amounts(("sort", _sort("region")))
    broken_before = _text_amounts(("sort", _sort("nowhere")))

    for flow in (fine, broken_before):
        events = _run(_session(flow), flow, [*_change_select(new_name="revenue"), _Step(content="Renamed.")])
        assert events[-1].payload["diff_payload"]["warnings"] == []


def test_a_later_change_sets_the_warning_of_a_step_staged_on_it_right() -> None:
    flow = _text_amounts()
    to_number, to_date = _change_select(data_type="Float64"), _change_select(data_type="Date")
    total = _add_cycle("group_by", 2, _TOTAL)

    breaks = _run(_session(flow), flow, [*to_number, *total, *to_date, _Step(content="Done.")])
    repairs = _run(_session(flow), flow, [*to_date, *total, *to_number, _Step(content="Done.")])

    [warning] = breaks[-1].payload["diff_payload"]["warnings"]
    assert (warning["kind"], warning["node_id"]) == ("will_fail", 3)
    assert repairs[-1].payload["diff_payload"]["warnings"] == []


# A step with two inputs that loses one


def _joined(node_type: str = "join") -> FlowGraph:
    flow = _with_filter(_make_flow())
    join = {
        "join_input": {
            "join_mapping": [{"left_col": "order_id", "right_col": "order_id"}],
            "left_select": {"renames": [{"old_name": "order_id"}]},
            "right_select": {"renames": [{"old_name": "order_id"}, {"old_name": "amount"}]},
        }
    }
    gate = {"gate_input": {"condition_source": "formula", "formula": "[amount] > 1"}}
    body = join if node_type == "join" else gate
    settings = schemas.get_settings_class_for_node_type(node_type).model_validate({"flow_id": 1, "node_id": 3, **body})
    getattr(flow, f"add_{node_type}")(settings)
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 3, "main"))
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(2, 3, "right"))
    return flow


def _wire(source: int, side: str) -> diff_module.StagedConnection:
    return diff_module.StagedConnection(
        connection={
            "input_connection": {"node_id": 3, "connection_class": side},
            "output_connection": {"node_id": source, "connection_class": "output-0"},
        }
    )


@pytest.mark.parametrize(("source", "side"), [(1, "input-0"), (2, "input-1")])
def test_a_join_that_loses_one_input_is_named_on_the_change(source: int, side: str) -> None:
    flow = _joined()
    other = "input-1" if side == "input-0" else "input-0"
    lost = diff_module.GraphDiff(session_id="s", flow_id=1, connections_removed=[_wire(source, side)])
    refilled = lost.model_copy(update={"connections_added": [_wire(4, side)]})
    wrong_side = lost.model_copy(update={"connections_added": [_wire(4, other)]})

    assert diff_module.stranded_steps(flow, lost) == [3]
    assert diff_module.stranded_steps(flow, refilled) == []
    assert diff_module.stranded_steps(flow, wrong_side) == [3]
    [warning] = diff_module.stranded_warnings(flow, lost)
    assert "loses one of its two inputs by this change" in warning.message
    assert "a run will leave it and the steps after it out" in warning.message and "fail" not in warning.message


def test_a_deleted_step_that_fed_one_side_of_a_join_strands_it_and_a_gate_without_its_control_goes_on() -> None:
    gone = diff_module.GraphDiff(
        session_id="s", flow_id=1, deletions=[diff_module.StagedDeletion(delete_node_id=2)]
    )

    assert diff_module.stranded_steps(_joined(), gone) == [3]
    assert diff_module.stranded_steps(_joined("gate"), gone) == []


def test_a_run_that_disconnects_one_side_of_a_join_says_so_once() -> None:
    flow = _joined()
    cut = {"from_node_id": 2, "to_node_id": 3, "input_class": "input-1"}
    sess = _session(flow)

    events = _run(sess, flow, [_classify("disconnect"), _call(_DISCONNECT, cut), _Step(content="Done.")])

    assert "node 3 now has no input, or fewer than it needs, so a run leaves it out or fails on it" in _tool_replies(sess)[-1]
    [warning] = events[-1].payload["diff_payload"]["warnings"]
    assert warning["node_id"] == 3 and "loses one of its two inputs" in warning["message"]


@pytest.mark.parametrize("below", [(), (("sort", _sort("region")),)], ids=["on it", "a step below it"])
def test_a_step_that_uses_a_name_given_above_a_step_changed_earlier_is_not_refused(below) -> None:
    """The lower step's columns were worked out before the rename above it, so they are worked out again."""
    flow = _text_amounts(("sort", _sort("region")), *below)
    last = 3 + len(below)
    turned = {"sort_input": [{"column": "region", "how": "asc"}]}
    lower = [_classify("modify"), _call(_UPDATE, {"node_id": 3, "settings": {"depending_on_id": 2, **turned}})]

    uses = _add_cycle("sort", last, _sort("revenue"))
    events = _run(_session(flow), flow, [*lower, *_change_select(new_name="revenue"), *uses, _Step(content="Done.")])

    assert [e.payload["detail"] for e in events if e.event == "tool_call_rejected"] == []
    change = events[-1].payload["diff_payload"]
    assert [c["name"] for c in change["additions"][0]["predicted_output_schema"]] == ["region", "revenue"]
    assert change["warnings"] == []


def test_a_staged_step_below_a_step_changed_after_it_gives_its_new_columns() -> None:
    flow = _text_amounts()
    rid = _add_cycle("record_id", 2, {"record_id_input": {"output_column_name": "rid"}})
    sess = _session(flow)

    steps = [*rid, *_change_select(new_name="revenue"), *_add_cycle("sort", 3, _sort("revenue"))]
    refused_old = _add_cycle("sort", 3, _sort("amt"))
    events = _run(sess, flow, [*steps, *refused_old, *[_Step(content="It has no amt.")] * 3])

    [refused] = [e for e in events if e.event == "tool_call_rejected"]
    assert "missing columns: amt" in refused.payload["detail"]


def test_a_reverted_change_gives_the_steps_below_it_their_old_columns_back() -> None:
    flow = _text_amounts(("sort", _sort("region")))
    current = flow.get_node(2).setting_input.model_dump(mode="json")
    revert = [_classify("modify"), _call(_UPDATE, {"node_id": 2, "settings": current})]
    turned = {"sort_input": [{"column": "region", "how": "asc"}]}
    lower = [_classify("modify"), _call(_UPDATE, {"node_id": 3, "settings": {"depending_on_id": 2, **turned}})]

    steps = [*_change_select(new_name="revenue"), *lower, *revert, *_add_cycle("sort", 3, _sort("amt"))]
    events = _run(_session(flow), flow, [*steps, _Step(content="Done.")])

    assert [e.payload["detail"] for e in events if e.event == "tool_call_rejected"] == []


# A step of the canvas that is pointed at another step


def _formula(name: str, depends_on: int) -> dict[str, Any]:
    return {"depending_on_id": depends_on, "functions": [{"field": {"name": name}, "function": "[amt]"}]}


def _with_total_beside() -> FlowGraph:
    """Amounts (1), a Select (2) and a Sort on it (3), beside it a Formula on the Select that makes total (4)."""
    flow = _text_amounts(("sort", _sort("region")))
    flow.add_formula(input_schema.NodeFormula.model_validate({"flow_id": 1, "node_id": 4, **_formula("total", 2)}))
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(2, 4))
    flow.get_node(4).get_predicted_schema()
    return flow


def _point(node_id: int, at: int, column: str) -> list[_Step]:
    settings = {"depending_on_id": at, **_sort(column)}
    return [_classify("modify"), _call(_UPDATE, {"node_id": node_id, "settings": settings})]


def _names(change: dict[str, Any]) -> list[str]:
    return [column["name"] for column in change["predicted_output_schema"] or []]


def test_a_step_pointed_at_the_step_that_makes_its_column_is_judged_by_that_step() -> None:
    flow = _with_total_beside()

    events = _run(_session(flow), flow, [*_point(3, 4, "total"), _Step(content="Sorted on total.")])

    change = events[-1].payload["diff_payload"]
    assert change["warnings"] == [] and _names(change["modifications"][0]) == ["region", "amt", "total"]
    staged = diff_module.get_diff(change["diff_id"])
    assert diff_checks.first_failure(staged, flow) is None and staged.warnings == []
    diff_module.apply_diff(flow, staged)
    assert [source.node_id for source in flow.get_node(3).node_inputs.main_inputs] == [4]


def test_a_step_pointed_past_the_step_that_makes_a_column_warns_of_the_step_below_that_uses_it() -> None:
    flow = _text_amounts(("formula", _formula("x", 2)), ("sort", _sort("region")), ("sort", _sort("x")))

    events = _run(_session(flow), flow, [*_point(4, 2, "region"), _Step(content="Skipped the formula.")])

    change = events[-1].payload["diff_payload"]
    [warning] = change["warnings"]
    assert (warning["kind"], warning["node_id"]) == ("will_fail", 5) and "x" in warning["message"]
    assert _names(change["modifications"][0]) == ["region", "amt"]


def test_a_step_pointed_at_a_step_that_is_changed_afterwards_gives_that_steps_new_columns() -> None:
    flow = _with_total_beside()
    renamed = [_classify("modify"), _call(_UPDATE, {"node_id": 4, "settings": _formula("grand", 2)})]

    steps = [*_point(3, 4, "region"), *renamed, *_add_cycle("sort", 3, _sort("grand")), _Step(content="Done.")]
    events = _run(_session(flow), flow, steps)

    assert [e.payload["detail"] for e in events if e.event == "tool_call_rejected"] == []
    change = events[-1].payload["diff_payload"]
    assert change["warnings"] == [] and _names(change["additions"][0]) == ["region", "amt", "grand"]


# A column a step below names in settings its prediction does not check


_KEYS = [{"left_col": "region", "right_col": "region"}]
_READS_REGION: dict[str, dict[str, Any]] = {
    "join": {"join_input": {"join_mapping": _KEYS, "left_select": {"renames": []}, "right_select": {"renames": []}}},
    "fuzzy_match": {
        "join_input": {
            "join_mapping": [{**_KEYS[0], "threshold_score": 80.0, "fuzzy_type": "levenshtein"}],
            "left_select": {"renames": []},
            "right_select": {"renames": []},
        }
    },
    "pivot": {
        "pivot_input": {"index_columns": [], "pivot_column": "region", "value_col": "amt", "aggregations": ["max"]}
    },
    "text_to_rows": {"text_to_rows_input": {"column_to_split": "region", "split_fixed_value": ","}},
    "graph_solver": {"graph_solver_input": {"col_from": "region", "col_to": "amt"}},
}


def _reads_region(node_type: str, right: int = 1) -> FlowGraph:
    """The amounts and their Select with ``node_type`` (3) below it; a join's right side reads ``right``."""
    flow = _text_amounts()
    settings = schemas.get_settings_class_for_node_type(node_type).model_validate(
        {"flow_id": 1, "node_id": 3, **_READS_REGION[node_type]}
    )
    getattr(flow, f"add_{node_type}")(settings)
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(2, 3, "main"))
    if node_type in ("join", "fuzzy_match"):
        add_connection(flow, input_schema.NodeConnection.create_from_simple_input(right, 3, "right"))
    return flow


def _without_region(how: str) -> dict[str, Any]:
    region = {"rename": {"new_name": "area"}, "drop": {"keep": False}, "leave": {}}[how]
    return {"depending_on_id": 1, "select_input": [{"old_name": "region", **region}, {"old_name": "amt"}]}


@pytest.mark.parametrize("how", ["rename", "drop"])
@pytest.mark.parametrize("node_type", list(_READS_REGION))
def test_a_column_taken_away_above_a_step_that_names_it_warns_on_both_paths(node_type: str, how: str) -> None:
    flow = _reads_region(node_type)
    call = _call(_UPDATE, {"node_id": 2, "settings": _without_region(how)})

    events = _run(_session(flow), flow, [_classify("modify"), call, _Step(content="Done.")])

    change = events[-1].payload["diff_payload"]
    quick = diff_module.get_diff(change["diff_id"]).model_copy(update={"warnings": []})
    assert diff_checks.first_failure(quick, flow) is None
    for warnings in (change["warnings"], [w.model_dump() for w in quick.warnings]):
        [warning] = warnings
        assert (warning["kind"], warning["node_id"]) == ("will_fail", 3) and "'region'" in warning["message"]


@pytest.mark.parametrize("node_type", list(_READS_REGION))
def test_a_step_that_keeps_the_column_it_names_or_missed_it_before_is_not_warned_of(node_type: str) -> None:
    fine, broken_before = _reads_region(node_type), _reads_region(node_type)
    before = {"flow_id": 1, "node_id": 2, **_without_region("drop")}
    broken_before.add_select(input_schema.NodeSelect.model_validate(before))
    turned = _without_region("leave")
    turned["select_input"].reverse()

    for flow, settings in ((fine, turned), (broken_before, _without_region("rename"))):
        call = _call(_UPDATE, {"node_id": 2, "settings": settings})
        events = _run(_session(flow), flow, [_classify("modify"), call, _Step(content="Done.")])

        assert events[-1].payload["diff_payload"]["warnings"] == []


def test_a_step_pointed_at_a_step_the_same_change_deletes_is_left_without_an_input() -> None:
    flow = _with_total_beside()
    sess = _session(flow)
    delete = [_classify("delete"), _call(_DELETE, {"node_id": 4})]

    events = _run(sess, flow, [*_point(3, 4, "region"), *delete, _Step(content="Done.")])

    change = events[-1].payload["diff_payload"]
    [warning] = change["warnings"]
    assert (warning["kind"], warning["node_id"]) == ("note", 3) and "left without an input" in warning["message"]
    assert "node 3 now has no input" in _tool_replies(sess)[-1]
    assert _names(change["modifications"][0]) == []
    _apply(flow, events[-1])
    assert not flow.get_node(3).node_inputs.main_inputs


@pytest.mark.parametrize("node_type", ["join", "fuzzy_match"])
def test_a_step_that_reads_one_step_on_both_sides_is_judged_with_both(node_type: str) -> None:
    for how in ("rename", "drop", "leave"):
        flow = _reads_region(node_type, right=2)
        call = _call(_UPDATE, {"node_id": 2, "settings": _without_region(how)})

        events = _run(_session(flow), flow, [_classify("modify"), call, _Step(content="Done.")])

        change = events[-1].payload["diff_payload"]
        quick = diff_module.get_diff(change["diff_id"]).model_copy(update={"warnings": []})
        assert diff_checks.first_failure(quick, flow) is None
        for warnings in (change["warnings"], [w.model_dump() for w in quick.warnings]):
            told = [(w["kind"], w["node_id"], "'region'" in w["message"]) for w in warnings]
            assert told == ([] if how == "leave" else [("will_fail", 3, True)])
        _apply(flow, events[-1])
        assert flow.run_graph().success is (how == "leave")


def test_a_step_added_below_a_step_joined_with_itself_is_checked_over_the_changed_columns() -> None:
    flow = _reads_region("join", right=2)
    dropped = {"select_input": [{"old_name": "region"}, {"old_name": "amt", "keep": False}]}
    change = [_classify("modify"), _call(_UPDATE, {"node_id": 2, "settings": {"depending_on_id": 1, **dropped}})]
    adds = [*_add_cycle("sort", 3, _sort("amt")), _call(f"{_ADD}sort", _sort("region"))]

    events = _run(_session(flow), flow, [*change, *adds, _Step(content="Done.")])

    [rejected] = [e for e in events if e.event == "tool_call_rejected"]
    assert rejected.payload["reason"] == "unknown_columns" and "amt" in rejected.payload["detail"]


def _connection(source: int, target: int) -> input_schema.NodeConnection:
    return input_schema.NodeConnection.create_from_simple_input(source, target)


def _steps_run(flow: FlowGraph) -> tuple[bool, dict[int, bool | None]]:
    ran = flow.run_graph()
    return ran.success, {step.node_id: step.success for step in ran.node_step_result}


def test_a_run_leaves_a_join_that_lost_an_input_out_with_the_step_after_it_and_succeeds() -> None:
    """What the warning says a run does."""
    flow = _joined()
    flow.add_sort(input_schema.NodeSort.model_validate({"flow_id": 1, "node_id": 4, **_sort("order_id")}))
    add_connection(flow, _connection(3, 4))
    lost = diff_module.GraphDiff(session_id="s", flow_id=1, connections_removed=[_wire(2, "input-1")])
    assert _steps_run(flow) == (True, {1: True, 2: True, 3: True, 4: True})

    diff_module.apply_diff(flow, lost)

    assert _steps_run(flow) == (True, {1: True, 2: True})


def _sql_over_two(code: str) -> FlowGraph:
    flow = _with_filter(_make_flow())
    settings = {"flow_id": 1, "node_id": 3, "depending_on_ids": [1, 2], "sql_query_input": {"sql_code": code}}
    flow.add_sql_query(input_schema.NodeSqlQuery.model_validate(settings))
    for source in (1, 2):
        add_connection(flow, _connection(source, 3))
    return flow


_BOTH = "select a.order_id from input_1 a join input_2 b on a.order_id = b.order_id"


@pytest.mark.parametrize("source", [1, 2])
def test_a_sql_step_that_loses_an_input_its_query_reads_is_named_and_fails_the_run(source: int) -> None:
    flow = _sql_over_two(_BOTH)
    lost = diff_module.GraphDiff(session_id="s", flow_id=1, connections_removed=[_wire(source, "input-0")])

    [warning] = diff_module.stranded_warnings(flow, lost)
    diff_module.apply_diff(flow, lost)

    assert (warning.kind, warning.node_id) == ("will_fail", 3)
    assert "fewer inputs after this change than its query reads" in warning.message
    assert "will fail when the flow runs" in warning.message
    assert _steps_run(flow) == (False, {1: True, 2: True, 3: False})


def test_a_sql_step_is_named_only_when_its_query_misses_an_input_after_the_change() -> None:
    flow = _sql_over_two(_BOTH)
    lost = diff_module.GraphDiff(session_id="s", flow_id=1, connections_removed=[_wire(2, "input-0")])
    refilled = lost.model_copy(update={"connections_added": [_wire(4, "input-0")]})
    rewritten = diff_module.StagedSettingsUpdate(
        node_id=3, node_type="sql_query", new_settings={"sql_query_input": {"sql_code": "select * from input_1"}}
    )
    source_gone = diff_module.GraphDiff(
        session_id="s", flow_id=1, deletions=[diff_module.StagedDeletion(delete_node_id=2)]
    )

    assert diff_module.stranded_steps(flow, lost) == [3]
    assert diff_module.stranded_steps(flow, source_gone) == [3]
    assert diff_module.stranded_steps(flow, refilled) == []
    assert diff_module.stranded_steps(flow, lost.model_copy(update={"modifications": [rewritten]})) == []
    assert diff_module.stranded_steps(_sql_over_two("select * from input_1"), lost) == []
    for only_named in ("select * from input_1 -- not input_2", "/* no\ninput_2 */ select 'input_2' as x from input_1"):
        assert diff_module.stranded_steps(_sql_over_two(only_named), lost) == []


def test_a_code_step_left_without_an_input_is_run_and_not_called_left_out() -> None:
    flow = _with_code(_make_flow())
    cut = diff_module.StagedConnection(connection=_connection(1, 2).model_dump())
    lost = diff_module.GraphDiff(session_id="s", flow_id=1, connections_removed=[cut])

    [warning] = diff_module.stranded_warnings(flow, lost)
    diff_module.apply_diff(flow, lost)

    assert warning.kind == "will_fail"
    assert "left without an input" in warning.message and "it will fail when the flow runs" in warning.message
    assert _steps_run(flow) == (False, {1: True, 2: False})


def test_a_code_step_that_makes_its_own_frame_only_gets_a_note_when_it_loses_its_input() -> None:
    flow = _with_code(_make_flow())
    own = {"polars_code_input": {"polars_code": "output_df = pl.LazyFrame({'a': [1]})"}}
    rewritten = diff_module.StagedSettingsUpdate(
        node_id=2, node_type="polars_code", old_settings=flow.get_node(2).setting_input.model_dump(), new_settings=own
    )
    cut = diff_module.StagedConnection(connection=_connection(1, 2).model_dump())
    lost = diff_module.GraphDiff(session_id="s", flow_id=1, connections_removed=[cut], modifications=[rewritten])

    [warning] = diff_module.stranded_warnings(flow, lost)

    assert warning.kind == "note" and "it can fail when the flow runs" in warning.message


# What staged connections mean for the steps they give other inputs

_MAKES_TOTAL = {"functions": [{"field": {"name": "total"}, "function": "[amount] * 2"}]}


def _with_sorts(flow: FlowGraph, *ids: int) -> FlowGraph:
    """Sort steps ``ids`` in a chain below the filter (2)."""
    for source, node_id in zip((2, *ids), ids, strict=False):
        settings = {"flow_id": 1, "node_id": node_id, "depending_on_id": source, **_sort()}
        flow.add_sort(input_schema.NodeSort.model_validate(settings))
        add_connection(flow, _connection(source, node_id))
        flow.get_node(node_id).get_predicted_schema()
    return flow


def _cut(source: int, target: int) -> list[_Step]:
    return [_classify("disconnect"), _call(_DISCONNECT, {"from_node_id": source, "to_node_id": target})]


def _wire_up(source: int, target: int) -> list[_Step]:
    args = {"from_node_id": source, "to_node_id": target}
    return [_classify("connect"), _call("flowfile.graph.connect", args)]


def _sort_by(node_id: int, column: str) -> list[_Step]:
    return [_classify("modify"), _call(_UPDATE, {"node_id": node_id, "settings": _sort(column)})]


def _refusals(events: list[PlannerEvent]) -> list[str]:
    return [e.payload["detail"] for e in events if e.event == "tool_call_rejected"]


@pytest.mark.parametrize("cut_first", [True, False], ids=["disconnected first", "disconnected last"])
def test_a_canvas_step_connected_to_a_staged_formula_may_use_its_column(cut_first: bool) -> None:
    flow = _with_sorts(_with_filter(_make_flow()), 3)
    uses = [*_wire_up(4, 3), *_sort_by(3, "total")]
    rewired = [*_cut(2, 3), *uses] if cut_first else [*uses, *_cut(2, 3)]

    steps = [*_add_cycle("formula", 2, _MAKES_TOTAL), *rewired, _Step(content="Done.")]
    events = _run(_session(flow), flow, steps)

    assert _refusals(events) == []
    change = events[-1].payload["diff_payload"]
    assert change["modifications"][0]["node_id"] == 3 and change["warnings"] == []
    assert "total" in [c["name"] for c in change["modifications"][0]["predicted_output_schema"]]
    _apply(flow, events[-1])
    assert [n.node_id for n in flow.get_node(3).node_inputs.main_inputs] == [4]
    assert _steps_run(flow) == (True, {1: True, 2: True, 3: True, 4: True})


@pytest.mark.parametrize("target", [3, 5], ids=["on it", "below it"])
def test_a_step_added_below_a_reconnected_step_may_use_the_new_column(target: int) -> None:
    flow = _with_sorts(_with_filter(_make_flow()), 3, 5)
    wiring = [*_add_cycle("formula", 2, _MAKES_TOTAL), *_cut(2, 3), *_wire_up(6, 3)]

    events = _run(_session(flow), flow, [*wiring, *_add_cycle("sort", target, _sort("total")), _Step(content="Done.")])

    assert _refusals(events) == []
    assert events[-1].payload["diff_payload"]["warnings"] == []


def test_a_canvas_step_below_a_reconnected_step_may_use_the_new_column() -> None:
    flow = _with_sorts(_with_filter(_make_flow()), 3, 5)
    wiring = [*_add_cycle("formula", 2, _MAKES_TOTAL), *_cut(2, 3), *_wire_up(6, 3)]

    events = _run(_session(flow), flow, [*wiring, *_sort_by(5, "total"), _Step(content="Done.")])

    assert _refusals(events) == []


def test_a_staged_step_connected_to_another_staged_step_is_checked_against_that_one() -> None:
    flow = _with_filter(_make_flow())
    steps = [*_add_cycle("sort", 2, _sort()), *_add_cycle("formula", 2, _MAKES_TOTAL), *_cut(2, 3), *_wire_up(4, 3)]

    events = _run(_session(flow), flow, [*steps, *_sort_by(3, "total"), _Step(content="Done.")])

    assert _refusals(events) == []
    _apply(flow, events[-1])
    assert [n.node_id for n in flow.get_node(3).node_inputs.main_inputs] == [4]


def _below_a_formula() -> FlowGraph:
    """The filter (2), a formula on it that makes ``total`` (3), and a sort on the formula (4)."""
    flow = _with_filter(_make_flow())
    flow.add_formula(
        input_schema.NodeFormula.model_validate({"flow_id": 1, "node_id": 3, "depending_on_id": 2, **_MAKES_TOTAL})
    )
    flow.add_sort(input_schema.NodeSort.model_validate({"flow_id": 1, "node_id": 4, "depending_on_id": 3, **_sort()}))
    for source, target in ((2, 3), (3, 4)):
        add_connection(flow, _connection(source, target))
        flow.get_node(target).get_predicted_schema()
    return flow


def test_a_step_moved_off_the_step_that_makes_a_column_may_not_use_it() -> None:
    flow = _below_a_formula()
    gave_up = [_Step(content="It has no total.")] * 3

    events = _run(_session(flow), flow, [*_cut(3, 4), *_wire_up(2, 4), *_sort_by(4, "total"), *gave_up])

    [refused] = _refusals(events)
    assert "missing columns: total" in refused


def test_a_step_only_disconnected_from_the_step_that_makes_its_column_is_warned_about() -> None:
    flow = _below_a_formula()

    events = _run(_session(flow), flow, [*_cut(3, 4), *_sort_by(4, "total"), _Step(content="Done.")])

    [warning] = events[-1].payload["diff_payload"]["warnings"]
    assert warning["node_id"] == 4 and "left without an input" in warning["message"]


def test_a_join_changed_between_losing_a_side_and_getting_a_staged_one_is_not_refused() -> None:
    flow = _joined()
    changed = flow.get_node(3).setting_input.model_dump(mode="json")
    changed["join_input"]["how"] = "left"
    right = {"to_node_id": 3, "input_class": "input-1"}
    steps = [
        *_add_cycle("formula", 2, _MAKES_TOTAL),
        _classify("disconnect"),
        _call(_DISCONNECT, {"from_node_id": 2, **right}),
        _classify("modify"),
        _call(_UPDATE, {"node_id": 3, "settings": changed}),
        _classify("connect"),
        _call("flowfile.graph.connect", {"from_node_id": 4, **right}),
    ]

    events = _run(_session(flow), flow, [*steps, _Step(content="Done.")])

    assert _refusals(events) == [] and events[-1].payload["diff_payload"]["warnings"] == []
    _apply(flow, events[-1])
    assert flow.get_node(3).node_inputs.right_input.node_id == 4
    assert _steps_run(flow)[0]


def _code_on_the_filter(flow: FlowGraph) -> FlowGraph:
    """A Polars code step (3) that reads the filter (2)."""
    settings = {"flow_id": 1, "node_id": 3, "depending_on_ids": [2], **_code("output_df = input_df")}
    flow.add_polars_code(input_schema.NodePolarsCode.model_validate(settings))
    add_connection(flow, _connection(2, 3))
    return flow


def _code(code: str) -> dict[str, Any]:
    return {"polars_code_input": {"polars_code": code}}


def _set(node_id: int, settings: dict[str, Any]) -> list[_Step]:
    return [_classify("modify"), _call(_UPDATE, {"node_id": node_id, "settings": settings})]


_OLD, _NEW = _cut(2, 3), _wire_up(1, 3)


@pytest.mark.parametrize("staged", [False, True], ids=["canvas step", "staged step"])
@pytest.mark.parametrize(
    ("before", "after"),
    [(_OLD, _NEW), (_NEW, _OLD), ([*_OLD, *_NEW], [])],
    ids=["between", "between, connected first", "after"],
)
def test_polars_code_may_change_at_any_point_while_its_step_is_moved(staged: bool, before, after) -> None:
    flow = _with_filter(_make_flow())
    start = _add_cycle("polars_code", 2, _code("output_df = input_df")) if staged else []
    if not staged:
        _code_on_the_filter(flow)
    change = _set(3, _code("output_df = input_df.select('amount')"))

    events = _run(_session(flow), flow, [*start, *before, *change, *after, _Step(content="Done.")])

    assert _refusals(events) == [] and events[-1].payload["diff_payload"]["warnings"] == []
    _apply(flow, events[-1])
    assert [n.node_id for n in flow.get_node(3).node_inputs.main_inputs] == [1]
    assert _steps_run(flow) == (True, {1: True, 2: True, 3: True})


@pytest.mark.parametrize("staged", [False, True], ids=["canvas step", "staged step"])
def test_polars_code_that_fits_neither_its_old_nor_its_new_inputs_is_refused(staged: bool) -> None:
    flow = _with_filter(_make_flow())
    start = _add_cycle("polars_code", 2, _code("output_df = input_df")) if staged else []
    if not staged:
        _code_on_the_filter(flow)
    wrong = _set(3, _code("output_df = input_df_3"))
    gave_up = [_Step(content="It has no third input.")] * 3

    events = _run(_session(flow), flow, [*start, *_NEW, *wrong, *gave_up])

    [refused] = _refusals(events)
    assert "`input_df_3` is not defined" in refused


@pytest.mark.parametrize(
    ("node_type", "first", "then"),
    [
        ("sort", _sort(), _sort("total")),
        ("filter", _EU, {"filter_input": {"filter_type": "advanced", "advanced_filter": "[total] > 1"}}),
        (
            "formula",
            {"functions": [{"field": {"name": "x"}, "function": "[amount]"}]},
            {"functions": [{"field": {"name": "x"}, "function": "[total] + 1"}]},
        ),
        (
            "sql_query",
            {"sql_query_input": {"sql_code": "select amount from input_1"}},
            {"sql_query_input": {"sql_code": "select total from input_1"}},
        ),
    ],
)
def test_a_staged_step_changed_between_its_old_and_its_new_input_is_not_refused(node_type, first, then) -> None:
    flow = _with_filter(_make_flow())
    steps = [*_add_cycle(node_type, 2, first), *_add_cycle("formula", 2, _MAKES_TOTAL)]
    steps += [*_cut(2, 3), *_set(3, then), *_wire_up(4, 3)]

    events = _run(_session(flow), flow, [*steps, _Step(content="Done.")])

    assert _refusals(events) == [] and events[-1].payload["diff_payload"]["warnings"] == []
    _apply(flow, events[-1])
    assert [n.node_id for n in flow.get_node(3).node_inputs.main_inputs] == [4]
    assert _steps_run(flow) == (True, {1: True, 2: True, 3: True, 4: True})


def test_a_staged_join_changed_between_losing_a_side_and_getting_another_is_not_refused() -> None:
    flow = _joined()
    body = flow.get_node(3).setting_input.model_dump(mode="json", include={"join_input"})
    flow.delete_node(3)
    renames = [{"old_name": "order_id"}, {"old_name": "total"}]
    changed = {"join_input": {**body["join_input"], "how": "left", "right_select": {"renames": renames}}}
    ends = {"left_input_node_id": 1, "right_input_node_id": 2}
    right = {"to_node_id": 3, "input_class": "input-1"}
    steps = [
        _classify("add"),
        _call(PICK_NODE_TYPE_TOOL_NAME, {"node_type": "join", "rationale": "x"}),
        _call(PICK_UPSTREAM_TOOL_NAME, {**ends, "rationale": "x"}),
        _call(f"{_ADD}join", body),
        *_add_cycle("formula", 2, _MAKES_TOTAL),
        _classify("disconnect"),
        _call(_DISCONNECT, {"from_node_id": 2, **right}),
        *_set(3, {"join_input": {**changed["join_input"], "how": "inner"}}),
        *_set(3, changed),
        _classify("connect"),
        _call("flowfile.graph.connect", {"from_node_id": 4, **right}),
    ]

    events = _run(_session(flow), flow, [*steps, _Step(content="Done.")])

    assert _refusals(events) == [] and events[-1].payload["diff_payload"]["warnings"] == []
    _apply(flow, events[-1])
    joined = flow.get_node(3)
    assert joined.node_inputs.right_input.node_id == 4 and joined.setting_input.join_input.how == "left"
    assert _steps_run(flow)[0]


def test_a_staged_step_only_connected_elsewhere_is_judged_by_the_input_it_then_has() -> None:
    """The staged change's own checks take a disconnection of a step it adds into account too."""
    flow = _below_a_formula()
    moved = [*_add_cycle("sort", 3, _sort("total")), *_cut(3, 5), *_wire_up(2, 5)]

    events = _run(_session(flow), flow, [*moved, _Step(content="Done.")])

    [warning] = events[-1].payload["diff_payload"]["warnings"]
    assert warning["node_id"] == 5 and warning["kind"] == "will_fail" and "total" in warning["message"]


def test_a_staged_step_moved_off_the_step_that_makes_a_column_may_not_use_it() -> None:
    flow = _below_a_formula()
    moved = [*_add_cycle("sort", 3, _sort()), *_cut(3, 5), *_wire_up(2, 5)]

    events = _run(_session(flow), flow, [*moved, *_sort_by(5, "total"), *[_Step(content="It has no total.")] * 3])

    [refused] = _refusals(events)
    assert "missing columns: total" in refused


# What the finished change says of code, SQL and joins whose inputs moved

_ONE = _code("output_df = input_df")
_TWO = _code("output_df = input_df_1.join(input_df_2, on='order_id')")


def _code_step(flow: FlowGraph, code: dict[str, Any], inputs: list[int], staged: bool) -> list[_Step]:
    """A Polars code step (3) on ``inputs``: on the canvas, or as the calls that stage it."""
    if staged:
        return [
            _classify("add"),
            _call(PICK_NODE_TYPE_TOOL_NAME, {"node_type": "polars_code", "rationale": "x"}),
            _call(PICK_UPSTREAM_TOOL_NAME, {"upstream_node_ids": inputs, "rationale": "x"}),
            _call(f"{_ADD}polars_code", code),
        ]
    flow.add_polars_code(input_schema.NodePolarsCode.model_validate({"flow_id": 1, "node_id": 3, **code}))
    for source in inputs:
        add_connection(flow, _connection(source, 3))
    return []


@pytest.mark.parametrize("staged", [False, True], ids=["canvas step", "staged step"])
@pytest.mark.parametrize(
    ("code", "inputs", "moves"),
    [(_ONE, [2], [*_OLD, *_set(3, _TWO), *_NEW]), (_TWO, [1, 2], _OLD), (_ONE, [2], _NEW)],
    ids=["code for two while moved to one", "one of two inputs cut", "a second input"],
)
def test_a_finished_change_whose_code_does_not_fit_its_inputs_warns(staged: bool, code, inputs, moves) -> None:
    flow = _with_filter(_make_flow())
    start = _code_step(flow, code, inputs, staged)

    events = _run(_session(flow), flow, [*start, *moves, _Step(content="Done.")])

    assert _refusals(events) == []
    [warning] = events[-1].payload["diff_payload"]["warnings"]
    assert (warning["kind"], warning["node_id"]) == ("will_fail", 3) and "not defined" in warning["message"]
    _apply(flow, events[-1])
    assert not _steps_run(flow)[0]


@pytest.mark.parametrize("staged", [False, True], ids=["canvas step", "staged step"])
def test_code_that_fits_the_inputs_it_ends_with_is_not_warned_of(staged: bool) -> None:
    flow = _with_filter(_make_flow())
    start = _code_step(flow, _ONE, [2], staged)

    events = _run(_session(flow), flow, [*start, *_NEW, *_set(3, _TWO), _Step(content="Done.")])

    assert _refusals(events) == [] and events[-1].payload["diff_payload"]["warnings"] == []
    _apply(flow, events[-1])
    assert _steps_run(flow)[0]


def test_a_code_step_that_loses_an_input_to_a_deletion_is_warned_of_unless_it_failed_before() -> None:
    delete = [_classify("delete"), _call(_DELETE, {"node_id": 2}), _Step(content="Done.")]
    for code, told in ((_TWO, [("will_fail", 3)]), (_code("output_df = nowhere"), [])):
        flow = _with_filter(_make_flow())
        _code_step(flow, code, [1, 2], staged=False)

        events = _run(_session(flow), flow, delete)

        change = events[-1].payload["diff_payload"]
        assert [(w["kind"], w["node_id"]) for w in change["warnings"]] == told
        quick = diff_module.get_diff(change["diff_id"]).model_copy(update={"warnings": []})
        assert diff_checks.first_failure(quick, flow) is None
        assert [(w.kind, w.node_id) for w in quick.warnings] == told


@pytest.mark.parametrize("how", ["cut", "delete"])
def test_a_sql_step_that_loses_a_table_is_warned_of_once_as_a_step_that_will_fail(how: str) -> None:
    flow = _sql_over_two(_BOTH)
    steps = _cut(2, 3) if how == "cut" else [_classify("delete"), _call(_DELETE, {"node_id": 2})]

    events = _run(_session(flow), flow, [*steps, _Step(content="Done.")])

    [warning] = events[-1].payload["diff_payload"]["warnings"]
    assert (warning["kind"], warning["node_id"]) == ("will_fail", 3)


@pytest.mark.parametrize("moved", [False, True], ids=["wired so", "wired so by the change"])
def test_a_changed_join_that_reads_one_step_on_both_sides_carries_no_note(moved: bool) -> None:
    flow = _joined()
    main = {"to_node_id": 3, "input_class": "input-0"}
    wiring = [
        _classify("disconnect"),
        _call(_DISCONNECT, {"from_node_id": 1, **main}),
        _classify("connect"),
        _call("flowfile.graph.connect", {"from_node_id": 2, **main}),
    ]
    if not moved:
        wiring = []
        flow.delete_node(3)
        join = _joined().get_node(3).setting_input
        flow.add_join(join)
        for side in ("main", "right"):
            add_connection(flow, input_schema.NodeConnection.create_from_simple_input(2, 3, side))
    changed = flow.get_node(3).setting_input.model_dump(mode="json")
    changed["join_input"]["how"] = "left"
    below = _add_cycle("sort", 3, _sort("order_id"))

    events = _run(_session(flow), flow, [*wiring, *_set(3, changed), *below, _Step(content="Done.")])

    assert _refusals(events) == []
    change = events[-1].payload["diff_payload"]
    assert change["warnings"] == []
    assert _names(change["modifications"][0]) and _names(change["additions"][0])
    _apply(flow, events[-1])
    assert _steps_run(flow)[0]


def test_a_staged_connection_that_is_cut_again_is_not_part_of_the_change() -> None:
    flow = _with_sorts(_with_filter(_make_flow()), 3)
    moves = [*_cut(2, 3), *_wire_up(4, 3), *_cut(4, 3), *_wire_up(1, 3)]

    events = _run(_session(flow), flow, [*_add_cycle("formula", 2, _MAKES_TOTAL), *moves, _Step(content="Done.")])

    change = events[-1].payload["diff_payload"]
    assert _refusals(events) == [] and change["warnings"] == []
    assert [c["connection"]["output_connection"]["node_id"] for c in change["connections_added"]] == [1]
    _apply(flow, events[-1])
    assert [n.node_id for n in flow.get_node(3).node_inputs.main_inputs] == [1]
    assert _steps_run(flow)[0]
