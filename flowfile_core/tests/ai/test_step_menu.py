"""Single-shot full gets the common steps whole and every other step through ``place_step``: one line each, the
settings on request or with a refusal, custom nodes included, and a step placed through it is a step like any other."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any

import pytest

from flowfile_core.ai import diff as diff_module
from flowfile_core.ai import sessions
from flowfile_core.ai.agents.planner import run_planner_session
from flowfile_core.ai.agents.planner.insertion import _resolve_insertion_context
from flowfile_core.ai.providers.base import ChatResponse, ToolCall, Usage
from flowfile_core.ai.tools import step_menu
from flowfile_core.ai.tools.executor import InsertionContext, execute_tool_call
from flowfile_core.ai.tools.executor.handlers.update import _apply_update_node_settings
from flowfile_core.ai.tools.registry import build_tool_catalog
from flowfile_core.ai.tools.step_menu import DESCRIBE_STEP, IN_FULL, PLACE_STEP, as_add, describe, help_after, with_menu
from flowfile_core.configs import node_store
from flowfile_core.flowfile.flow_graph import FlowGraph
from flowfile_core.flowfile.node_designer import CustomNodeBase, NodeSettings, Section, TextInput
from flowfile_core.schemas import input_schema, schemas

_FLOW_ID = 9881
_ADD = "flowfile.graph.add_"


class MenuShout(CustomNodeBase):
    node_name: str = "Menu Shout"
    node_category: str = "Testing"
    title: str = "Menu Shout"
    intro: str = "Adds a mark to a column."
    settings_schema: NodeSettings = NodeSettings(main=Section(title="Main", mark=TextInput(label="Mark")))

    def process(self, *inputs):
        return inputs[0]


@pytest.fixture
def custom() -> Iterator[str]:
    node_store.add_to_custom_node_store(MenuShout)
    try:
        yield "menu_shout"
    finally:
        node_store.remove_from_custom_node_store("menu_shout")


@pytest.fixture
def flow() -> FlowGraph:
    settings = schemas.FlowSettings(
        flow_id=_FLOW_ID, execution_mode="Performance", execution_location="local", path="/tmp/test_step_menu"
    )
    graph = FlowGraph(flow_settings=settings, name="step_menu")
    columns = [input_schema.MinimalFieldInfo(name="name", data_type="String")]
    raw = input_schema.RawData(columns=columns, data=[["a", "b"]])
    graph.add_manual_input(input_schema.NodeManualInput(flow_id=_FLOW_ID, node_id=1, raw_data_format=raw))
    graph.get_node(1).get_predicted_schema()
    return graph


def _call(name: str, **arguments: Any) -> ToolCall:
    return ToolCall(id="c", name=name, arguments=arguments)


def _run(tool: str, args: dict[str, Any], flow: FlowGraph, **kwargs: Any) -> Any:
    return execute_tool_call(
        flow_id=_FLOW_ID,
        tool_name=tool,
        tool_args=args,
        insertion_context=InsertionContext(upstream_node_ids=[1]),
        session_id="menu",
        user_id=1,
        flow=flow,
        **kwargs,
    )


def test_the_common_steps_go_whole_and_every_other_step_is_one_line_of_place_step() -> None:
    full = build_tool_catalog(surface="agent_complex")
    steps = {t.name.removeprefix(_ADD) for t in full if t.name.startswith(_ADD)}

    sent = with_menu(full)

    assert IN_FULL <= steps
    whole = {t.name.removeprefix(_ADD): t for t in sent if t.name.startswith(_ADD)}
    assert set(whole) == IN_FULL
    [place] = [t for t in sent if t.name == PLACE_STEP]
    others = place.parameters["properties"]["node_type"]["enum"]
    assert set(others) == steps - IN_FULL - {"user_defined"}
    assert all(f"- `{node_type}`" in place.long_description for node_type in others)
    kept = [t for t in full if not t.name.startswith(_ADD)]
    assert [t for t in sent if not t.name.startswith(_ADD) and t.name != PLACE_STEP] == kept
    assert sum(len(str(t.parameters)) for t in sent) < sum(len(str(t.parameters)) for t in full) / 1.5


def test_place_step_becomes_the_call_of_the_step_it_names() -> None:
    call = as_add(
        _call(PLACE_STEP, node_type="add_cross_join", settings={"verify_integrity": True}, upstream_node_ids=[1, 2])
    )

    assert call.name == f"{_ADD}cross_join"
    assert call.arguments == {"verify_integrity": True, "upstream_node_ids": [1, 2]}
    as_text = as_add(_call(PLACE_STEP, node_type="cross_join", settings='{"verify_integrity": true}'))
    assert as_text.arguments == {"verify_integrity": True}
    for other in (_call(f"{_ADD}filter", a=1), _call(PLACE_STEP, settings={})):
        assert as_add(other) is other


def test_a_custom_nodes_form_values_land_where_they_are_saved(custom: str) -> None:
    for settings in ({"main": {"mark": "!"}}, {"settings": {"main": {"mark": "!"}}}):
        call = as_add(_call(PLACE_STEP, node_type=custom, settings=settings, upstream_node_ids=[1]))
        assert call.arguments == {"settings": {"main": {"mark": "!"}}, "upstream_node_ids": [1]}


def test_describe_gives_a_steps_settings_and_nothing_for_an_unknown_name() -> None:
    said = describe("fuzzy_match")

    assert said.startswith("### fuzzy_match") and "Settings (JSON Schema):" in said
    assert describe("add_fuzzy_match") == said
    assert describe("no_such_step") is None and describe("output") is None


def test_a_refused_step_gets_its_settings_once_and_a_step_with_a_tool_of_its_own_none() -> None:
    said = help_after(f"{_ADD}fuzzy_match", ["status: rejected"])

    assert said == describe("fuzzy_match")
    assert help_after(f"{_ADD}fuzzy_match", [said]) is None
    assert help_after(f"{_ADD}filter", []) is None and help_after("flowfile.graph.connect", []) is None


def test_describe_step_answers_text_and_refuses_an_unknown_step(flow: FlowGraph) -> None:
    told = _run(DESCRIBE_STEP, {"node_type": "fuzzy_match"}, flow)
    assert told.status == "applied" and told.extra["text"] == describe("fuzzy_match")

    refused = _run(DESCRIBE_STEP, {"node_type": "nope"}, flow)
    assert refused.status == "rejected" and "no step you can add" in refused.refusal_detail


@pytest.mark.parametrize(
    ("node_type", "said"),
    [("group_by", "groupby_input"), ("pivot", "pivot_input"), ("user_defined", "by its own node_type")]
)
def test_a_step_that_could_not_be_placed_is_refused_when_it_is_proposed(flow: FlowGraph, node_type, said) -> None:
    refused = _run(f"{_ADD}{node_type}", {"flow_id": _FLOW_ID, "node_id": 2, "depending_on_id": 1}, flow, mode="stage")

    assert refused.status == "rejected" and said in refused.refusal_detail


def test_a_step_that_takes_no_settings_is_not_asked_for_them(flow: FlowGraph) -> None:
    placed = _run(f"{_ADD}explore_data", {"flow_id": _FLOW_ID, "node_id": 2, "depending_on_id": 1}, flow, mode="stage")

    assert placed.status == "staged", placed.refusal_detail


def test_a_run_stages_a_custom_node_through_place_step_and_accepting_puts_it_on_the_canvas(flow: FlowGraph, custom: str) -> None:
    replies: list[Any] = [
        [_call(DESCRIBE_STEP, node_type=custom)],
        [_call(PLACE_STEP, node_type=custom, settings={"main": {"mark": "!"}}, upstream_node_ids=[1])],
        "Staged.",
    ]
    seen: list[list[Any]] = []

    class Provider:
        name = model = "fake"
        supports_tools = True
        supports_streaming = False

        async def chat(self, messages, **_kw) -> ChatResponse:  # type: ignore[no-untyped-def]
            seen.append(list(messages))
            reply = replies.pop(0)
            calls = reply if isinstance(reply, list) else []
            return ChatResponse(model="fake", content=None if calls else reply, tool_calls=calls, usage=Usage())

    session = sessions.AgentSession(
        flow_id=_FLOW_ID,
        user_id=7,
        user_prompt="mark the names",
        provider_name="fake",
        snapshot=sessions.capture_graph_snapshot(flow),
        send_values=True,
        surface="agent_complex",
        max_steps=5,
    )

    async def drain() -> list[Any]:
        return [e async for e in run_planner_session(session=session, flow=flow, provider=Provider())]

    try:
        events = asyncio.run(drain())
        diff_module.apply_diff(flow, diff_module.get_diff(session.diff_id))
    finally:
        sessions.clear_for_tests()
        diff_module.clear_for_tests()

    [complete] = [e for e in events if e.event == "complete"]
    [addition] = complete.payload["diff_payload"]["additions"]
    assert addition["node_type"] == custom and addition["settings"]["settings"] == {"main": {"mark": "!"}}
    [answer] = [m for m in seen[1] if m.role == "tool"]
    assert answer.name == DESCRIBE_STEP and custom in answer.content

    [node] = [n for n in flow.nodes if n.node_type == custom]
    assert node.setting_input.is_user_defined and node.setting_input.settings == {"main": {"mark": "!"}}
    assert [n.node_id for n in node.node_inputs.main_inputs] == [1]

    changed = node.setting_input.model_copy(update={"settings": {"main": {"mark": "?"}}})
    _apply_update_node_settings(flow, custom, changed)
    assert flow.get_node(node.node_id).setting_input.settings == {"main": {"mark": "?"}}


_FORM_SOURCE = """
from flowfile import node_designer as nd


class MenuShoutSettings(nd.NodeSettings):
    main: nd.Section = nd.Section(
        title="Main",
        column=nd.ColumnSelector(label="Column", required=True),
        mark=nd.TextInput(label="Mark", default="!"),
        split=nd.ToggleSwitch(label="Split", default=False),
    )
    groups: nd.Section = nd.Section(
        title="Groups",
        visible_when=nd.VisibleWhen(field="main.split"),
        by=nd.ColumnSelector(label="By", required=True),
    )


class MenuShout(nd.CustomNodeBase):
    node_name: str = "Menu Shout"
    settings_schema: MenuShoutSettings = MenuShoutSettings()

    def process(self, *inputs):
        return inputs[0]
"""


@pytest.mark.parametrize(
    ("values", "said"),
    [
        ({"main": {"column": "name"}}, None),
        ({"main": {"column": "name", "split": False}}, None),
        ({"main": {"column": "name", "split": True}}, "`groups.by` is required"),
        ({"main": {"column": "name", "split": True}, "groups": {"by": "name"}}, None),
        ({"options": {"column": "name"}}, "no section `options`"),
        ({"main": {"col": "name"}}, "no field `col`"),
        ({}, "`main.column` is required"),
    ],
)
def test_a_custom_nodes_values_are_checked_against_its_form_when_it_is_proposed(
    flow: FlowGraph, custom: str, monkeypatch, values, said
) -> None:
    entry = SimpleNamespace(source_text=_FORM_SOURCE, file_name="menu_shout.py", manifest=None)
    monkeypatch.setattr(step_menu, "_custom_node", lambda node_type: entry if node_type == custom else None)
    assert "`column` (Column): a column name, required" in describe(custom)
    assert "only while `main.split` is true" in describe(custom)
    assert "takes its fields by name" in step_menu.form_refusal(custom, {"main": "name"})

    args = {"flow_id": _FLOW_ID, "node_id": 2, "depending_on_ids": [1], "settings": values}
    result = _run(f"{_ADD}{custom}", args, flow, mode="stage")

    if said is None:
        assert result.status == "staged", result.refusal_detail
    else:
        assert result.status == "rejected" and said in result.refusal_detail


def _installed(monkeypatch, custom: str, inputs: int = 1, kernel: bool = False, named=None) -> None:
    """The custom node's file and template, with ``inputs`` inputs and perhaps run in a kernel."""
    environment = SimpleNamespace(kind="kernel" if kernel else "local", default_kernel_id=named)
    manifest = SimpleNamespace(intro="Marks.", title="Menu Shout", environment=environment)
    entry = SimpleNamespace(source_text=_FORM_SOURCE, file_name="menu_shout.py", manifest=manifest)
    monkeypatch.setattr(step_menu, "_custom_node", lambda node_type: entry if node_type == custom else None)
    template = node_store.node_dict[custom].model_copy(update={"input": inputs, "multi": inputs > 2})
    monkeypatch.setitem(node_store.node_dict, custom, template)


def test_a_custom_node_that_runs_in_a_kernel_is_left_to_the_person(flow: FlowGraph, custom: str, monkeypatch) -> None:
    _installed(monkeypatch, custom, kernel=True)
    args = {"flow_id": _FLOW_ID, "node_id": 2, "depending_on_ids": [1], "settings": {"main": {"column": "name"}}}

    refused = _run(f"{_ADD}{custom}", args, flow, mode="stage")

    assert refused.status == "rejected" and "only the person can pick" in refused.refusal_detail
    assert "only the person can pick" in describe(custom)

    _installed(monkeypatch, custom, kernel=True, named="k1")
    assert step_menu.kernel_refusal(custom, None) is None and "only the person" not in describe(custom)


@pytest.mark.parametrize(
    ("inputs", "given", "wired"),
    [(0, [], ([], None)), (0, [1], ([], None)), (1, [1], ([1], None)), (2, [1, 2], ([1], 2)), (3, [1, 2], ([1, 2], None))],
)
def test_a_custom_node_is_wired_to_the_inputs_it_has(flow: FlowGraph, custom, monkeypatch, inputs, given, wired) -> None:
    _installed(monkeypatch, custom, inputs=inputs)
    session = sessions.AgentSession(
        flow_id=_FLOW_ID,
        user_id=7,
        user_prompt="mark",
        provider_name="fake",
        snapshot=sessions.capture_graph_snapshot(flow),
        surface="agent_complex",
    )
    call = as_add(_call(PLACE_STEP, node_type=custom, settings={"main": {"column": "name"}}, upstream_node_ids=given))

    placed, _ = _resolve_insertion_context(session, call, flow)

    assert (placed.upstream_node_ids, placed.right_input_node_id) == wired


def test_a_custom_node_given_more_steps_than_it_has_inputs_is_refused(monkeypatch, custom: str) -> None:
    _installed(monkeypatch, custom, inputs=1)

    assert "reads from 1 step, and 2 were given" in step_menu.inputs_refusal(custom, 2)
    assert step_menu.inputs_refusal(custom, 1) is None and step_menu.inputs_refusal("filter", 9) is None


@pytest.mark.parametrize("wrapped", [True, False])
def test_a_change_to_a_custom_node_keeps_the_fields_it_does_not_name(flow, custom, monkeypatch, wrapped) -> None:
    _installed(monkeypatch, custom)
    saved = {"main": {"column": "name", "mark": "?"}}
    flow._place_user_defined_node(
        custom,
        input_schema.UserDefinedNode(
            flow_id=_FLOW_ID, node_id=2, depending_on_ids=[1], settings=saved, is_user_defined=True
        ),
    )

    def change(form: dict[str, Any]) -> Any:
        settings = {"settings": form} if wrapped else form
        args = {"node_id": 2, "settings": settings}
        return _run("flowfile.graph.update_node_settings", args, flow, mode="stage", send_values=True)

    staged = change({"main": {"mark": "!"}})
    assert staged.status == "staged", staged.refusal_detail
    assert staged.staged_node_payload["new_settings"]["settings"] == {"main": {"column": "name", "mark": "!"}}

    refused = change({"main": {"col": "name"}})
    assert refused.status == "rejected" and "no field `col`" in refused.refusal_detail


def test_a_change_to_a_custom_node_keeps_everything_else_and_shows_no_value_it_was_not_given(
    flow: FlowGraph, custom: str, monkeypatch
) -> None:
    _installed(monkeypatch, custom)
    flow._place_user_defined_node(
        custom,
        input_schema.UserDefinedNode(
            flow_id=_FLOW_ID,
            node_id=2,
            depending_on_ids=[1],
            settings={"main": {"column": "name", "mark": "secret"}},
            is_user_defined=True,
            is_flow_output=True,
            node_reference="marked",
        ),
    )

    def change(send_values: bool = False, **settings: Any) -> Any:
        args = {"node_id": 2, "settings": settings}
        return _run("flowfile.graph.update_node_settings", args, flow, mode="stage", send_values=send_values)

    shown = change(settings="<left out>", cache_results=True)
    assert shown.status == "staged", shown.refusal_detail
    assert "secret" not in str(shown.staged_node_payload["new_settings"])

    partial = change(settings={"main": {"column": "name"}}, cache_results=True)
    assert partial.staged_node_payload["new_settings"]["settings"]["main"] == {"column": "name", "mark": "<left out>"}

    with_values = change(send_values=True, main={"mark": "?"}).staged_node_payload["new_settings"]
    assert with_values["settings"]["main"] == {"column": "name", "mark": "?"}
    assert with_values["is_flow_output"] is True and with_values["node_reference"] == "marked"
    assert change(send_values=True, main={"mark": "secret"}).refusal_reason == "no_change"

    entry = diff_module.StagedToolEntry(
        tool_name="flowfile.graph.update_node_settings", staged_node_payload=partial.staged_node_payload
    )
    try:
        diff_module.apply_diff(flow, diff_module.bundle_staged_results([entry]).model_copy(update={"flow_id": _FLOW_ID}))
    finally:
        diff_module.clear_for_tests()
    saved = flow.get_node(2).setting_input
    assert saved.settings == {"main": {"column": "name", "mark": "secret"}} and saved.cache_results is True


def test_a_required_field_that_was_empty_before_does_not_stop_another_change(flow, custom, monkeypatch) -> None:
    _installed(monkeypatch, custom)
    empty: dict[str, Any] = {}

    assert "`main.column` is required" in step_menu.form_refusal(custom, empty)
    assert step_menu.form_refusal(custom, {"main": {"mark": "z"}}, given={"main": {"mark": "z"}}) is None
    cleared = {"main": {"column": ""}}
    assert "`main.column` is required" in step_menu.form_refusal(custom, cleared, given=cleared)
    opened = {"main": {"column": "name", "split": True}}
    assert "`groups.by` is required" in step_menu.form_refusal(custom, opened, given={"main": {"split": True}})
