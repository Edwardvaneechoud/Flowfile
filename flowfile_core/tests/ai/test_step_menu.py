"""Single-shot full gets the common steps whole and every other step through ``place_step``: one line each, the
settings on request or with a refusal, custom nodes included, and a step placed through it is a step like any other.
A run handed over with the steps it needs gets every step through ``place_step`` and reads the named ones in its
opening message, so two such runs share their tools and system prompt."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any

import pytest

from flowfile_core.ai import diff as diff_module
from flowfile_core.ai import data_rule, sessions
from flowfile_core.ai.agents.planner import run_planner_session, turn_tools
from flowfile_core.ai.agents.planner import messages as planner_messages
from flowfile_core.ai.agents.planner.catalog import named_steps
from flowfile_core.ai.agents.planner.insertion import _resolve_insertion_context
from flowfile_core.ai.context import builder
from flowfile_core.ai.providers.base import ChatResponse, ToolCall, Usage
from flowfile_core.ai.tools import step_menu
from flowfile_core.ai.tools.executor import InsertionContext, execute_tool_call
from flowfile_core.ai.tools.executor.handlers.update import _apply_update_node_settings
from flowfile_core.ai.tools.registry import build_tool_catalog
from flowfile_core.ai.tools.node_docs import POLARS_CODE_FACTS
from flowfile_core.ai.tools.step_menu import (
    DESCRIBE_STEP,
    IN_FULL,
    PLACE_STEP,
    as_add,
    describe,
    held,
    help_after,
    is_scoped,
    with_menu,
)
from flowfile_core.configs import node_store
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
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
    assert help_after(f"{_ADD}fuzzy_match", [f"status: rejected | detail: no\n{said}"]) is None
    assert help_after(f"{_ADD}filter", []) is None and help_after("flowfile.graph.connect", []) is None


def test_a_refused_step_gets_its_settings_when_this_call_has_no_tool_for_it_whatever_step_it_is() -> None:
    assert help_after(f"{_ADD}filter", [], frozenset()) == describe("filter")
    assert help_after(f"{_ADD}filter", [], frozenset({"filter"})) is None
    assert help_after(f"{_ADD}fuzzy_match", [], frozenset({"fuzzy_match"})) is None
    assert help_after(f"{_ADD}filter", ["## Steps\n\n" + describe("filter")], frozenset()) is None
    # another step's description, or a step whose name only starts the same, does not count
    assert help_after(f"{_ADD}filter", [describe("sort"), "### filter_rows\nx"], frozenset()) == describe("filter")


def test_a_step_the_call_already_holds_is_answered_in_one_line(custom: str) -> None:
    full = build_tool_catalog(surface="agent_complex")

    own = held("add_filter", with_menu(full), [])
    assert own is not None and f"`{_ADD}filter`" in own and "Settings (JSON Schema)" not in own
    told = held("fuzzy_match", with_menu(full), [f"status: applied | {describe('fuzzy_match')}"])
    assert told == "The settings of `fuzzy_match` are in this conversation already, under `### fuzzy_match`."
    assert held(custom, with_menu(full, frozenset(), {}), [describe(custom)]) is not None
    assert held("fuzzy_match", with_menu(full), [None, "status: rejected", describe("join")]) is None
    assert held("filter", with_menu(full, frozenset(), {}), []) is None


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

    with monkeypatch.context() as kept:
        kept.setattr(data_rule, "flow_kept_columns", lambda *_a: frozenset({"iban"}))
        with_a_kept_column = change(send_values=True, cache_results=True, settings={"main": {"column": "name"}})
    assert "secret" not in str(with_a_kept_column.staged_node_payload["new_settings"])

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


def _named(flow: FlowGraph, *steps: str, **kwargs: Any) -> sessions.AgentSession:
    """A run the one-call path handed over with the steps it needs."""
    return sessions.AgentSession(
        flow_id=_FLOW_ID,
        user_id=7,
        user_prompt="do it",
        provider_name="fake",
        snapshot=sessions.capture_graph_snapshot(flow),
        surface="agent_complex",
        needed_steps=list(steps),
        **kwargs,
    )


def _whole(tools: list[Any]) -> set[str]:
    return {t.name.removeprefix(_ADD) for t in tools if t.name.startswith(_ADD)}


@pytest.mark.parametrize("steps", [(), ("no_such_step",), ("user_defined",), ("output",)])
def test_a_run_with_no_step_named_that_it_may_place_is_offered_what_it_always_was(flow: FlowGraph, steps) -> None:
    session = _named(flow, *steps)
    tools, _ = turn_tools(session, flow)

    assert tools == with_menu(build_tool_catalog(surface="agent_complex"))
    assert not is_scoped(tools) and named_steps(session) == []
    assert planner_messages.NAMED_STEPS_HEADING not in _start(flow, *steps).opening


def test_a_run_that_named_its_steps_gets_every_step_by_name_and_none_whole(flow: FlowGraph) -> None:
    session = _named(flow, "fuzzy_match", "no_such_step", "fuzzy_match")
    tools, _ = turn_tools(session, flow)

    assert named_steps(session) == ["fuzzy_match"] and _whole(tools) == set()
    every, _ = turn_tools(_named(flow), flow)
    [place] = [t for t in tools if t.name == PLACE_STEP]
    [place_before] = [t for t in every if t.name == PLACE_STEP]
    placeable = set(place.parameters["properties"]["node_type"]["enum"])
    assert placeable == _whole(every) | set(place_before.parameters["properties"]["node_type"]["enum"])
    assert all(describe(step) for step in placeable)
    assert {t.name for t in every} - {t.name for t in tools} == {f"{_ADD}{step}" for step in IN_FULL}
    assert {t.name for t in tools} - {t.name for t in every} == set()
    assert is_scoped(tools)


def test_the_steps_of_a_run_that_named_its_steps_are_listed_by_name_and_the_others_one_line_each(
    flow: FlowGraph, custom: str
) -> None:
    short, _ = turn_tools(_named(flow, "union"), flow)
    long, _ = turn_tools(_named(flow), flow)
    [place] = [t for t in short if t.name == PLACE_STEP]
    [place_long] = [t for t in long if t.name == PLACE_STEP]
    listed = place.long_description

    assert all(f"`{step}`" in listed for step in place.parameters["properties"]["node_type"]["enum"])
    assert "`union` (tables under each other)" in listed and "`filter` (Filter data)" in listed
    assert "`record_count` (how many rows)" in listed
    assert "`group_by`," in listed and f"`{custom}` (Menu Shout)" in listed
    assert "\n- `" not in listed and "\n- `" in place_long.long_description
    assert listed.partition("\n")[0] == place_long.long_description.partition("\n")[0]
    assert place.description == place_long.description and DESCRIBE_STEP in listed
    steps = [t for t in build_tool_catalog(surface="agent_complex") if t.name.startswith(_ADD)]
    assert len(listed) < sum(len(step_menu._line(t)) for t in steps) / 2


def test_the_sources_go_whole_on_a_flow_that_started_empty_and_the_catalogs_reader_with_a_listed_table(flow) -> None:
    empty = FlowGraph(flow_settings=flow.flow_settings.model_copy(), name="empty")
    session = _named(empty, "union")
    before, _ = turn_tools(session, empty)
    assert _whole(before) == {"catalog_reader", "manual_input", "read"}
    session.staged_node_ids = [1]
    after, _ = turn_tools(session, empty)
    assert _whole(after) == {"catalog_reader", "manual_input", "read"}

    listed, _ = turn_tools(_named(flow, "union", catalog_offered=[{"id": 3}]), flow)
    assert _whole(listed) == {"catalog_reader"}


class _Start:
    """What the first call of a Single-shot run sends: its tools, its system prompt and its opening message."""

    def __init__(self, flow: FlowGraph, session: sessions.AgentSession) -> None:
        session.messages = planner_messages._build_initial_messages(flow, session)
        self.tools, _ = turn_tools(session, flow)
        planner_messages._refresh_system_prompt_for_stage(session, flow, self.tools)
        self.system = session.messages[0].content
        self.opening = session.messages[1].content
        self.fixed = (self.system, str([tool.model_dump() for tool in self.tools]))


def _start(flow: FlowGraph, *steps: str, **kwargs: Any) -> _Start:
    return _Start(flow, _named(flow, *steps, **kwargs))


def _with(flow: FlowGraph, node_type: str) -> FlowGraph:
    """``flow`` with a step of ``node_type`` on node 1: a formula, an advanced filter, a sort or Polars code."""
    base = {"flow_id": _FLOW_ID, "node_id": 2, "depending_on_id": 1}
    if node_type == "formula":
        function = {"field": {"name": "loud", "data_type": "String"}, "function": "uppercase([name])"}
        flow.add_formula(input_schema.NodeFormula.model_validate({**base, "function": function}))
    elif node_type == "filter":
        advanced = {"mode": "advanced", "advanced_filter": "[name] = 'a'"}
        flow.add_filter(input_schema.NodeFilter.model_validate({**base, "filter_input": advanced}))
    elif node_type == "sort":
        flow.add_sort(input_schema.NodeSort.model_validate({**base, "sort_input": [{"column": "name"}]}))
    else:
        code = {"polars_code": "output_df = input_df"}
        del base["depending_on_id"]
        settings = {**base, "depending_on_ids": [1], "polars_code_input": code}
        flow.add_polars_code(input_schema.NodePolarsCode.model_validate(settings))
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
    return flow


def test_runs_that_named_different_steps_share_one_set_of_tools_and_one_system_prompt(
    flow: FlowGraph, custom: str, monkeypatch
) -> None:
    _installed(monkeypatch, custom)
    named = [("union",), ("fuzzy_match",), ("window_functions", "read"), (custom,), ("formula",), ("polars_code",)]

    starts = {_start(flow, *steps).fixed for steps in named}
    on_other_canvases = {_start(_with(flow, kind), "union").fixed for kind in ("formula",)}

    assert len(starts) == 1 and on_other_canvases == starts
    assert _start(flow).fixed not in starts
    system, _ = next(iter(starts))
    assert builder._FORMULA_REFERENCE_HEADER not in system and POLARS_CODE_FACTS not in system
    assert f"### {_ADD}" not in system and "### fuzzy_match" not in system


def test_the_opening_message_describes_the_named_steps_as_describe_step_answers_them(
    flow: FlowGraph, custom: str, monkeypatch
) -> None:
    _installed(monkeypatch, custom)
    opening = _start(flow, "fuzzy_match", custom).opening

    heading = planner_messages.NAMED_STEPS_HEADING
    assert opening.count(heading) == 1 and opening.index(heading) < opening.index("## Goal")
    assert describe("fuzzy_match") in opening and describe(custom) in opening
    assert "only while `main.split` is true" in opening and PLACE_STEP in opening and DESCRIBE_STEP in opening
    for other in ("### filter", "### union", builder._FORMULA_REFERENCE_HEADER, builder.SOURCE_SECTION):
        assert other not in opening, other
    staged = _named(flow, "fuzzy_match")
    staged.surface = "agent_staged"
    assert heading not in planner_messages._build_initial_messages(flow, staged)[1].content


def test_the_formula_functions_reach_a_run_that_named_its_steps_only_with_a_step_that_writes_a_formula(
    flow: FlowGraph,
) -> None:
    header = builder._FORMULA_REFERENCE_HEADER

    without = _start(flow, "union")
    assert header not in without.system and header not in without.opening
    for step in ("formula", "multi_field_formula", "filter", "gate"):
        named = _start(flow, "union", step)
        assert header not in named.system and named.opening.count(header) == 1, step
    assert header not in _start(_with(flow, "sort"), "union").opening


@pytest.mark.parametrize("kind", ["formula", "filter"])
def test_a_canvas_step_that_holds_formula_text_brings_the_functions_to_a_run_that_named_its_steps(flow, kind) -> None:
    header = builder._FORMULA_REFERENCE_HEADER

    named = _start(_with(flow, kind), "union")
    assert header not in named.system and named.opening.count(header) == 1
    both = _start(flow, "union", "formula")
    assert both.opening.count(header) == 1
    # a run that named no step holds them in its system prompt, as it always did
    every = _start(flow)
    assert every.system.count(header) == 1 and header not in every.opening


def test_a_run_that_named_its_steps_reads_how_polars_code_behaves_when_the_canvas_holds_such_a_step(flow) -> None:
    plain = _start(flow, "union")
    assert POLARS_CODE_FACTS not in plain.system and POLARS_CODE_FACTS not in plain.opening

    coded = _with(flow, "polars_code")
    named = _start(coded, "union")
    assert POLARS_CODE_FACTS not in named.system and named.opening.count(POLARS_CODE_FACTS) == 1
    assert builder._POLARS_CODE_HEADER in named.opening
    described = _start(coded, "polars_code")
    assert described.opening.count(POLARS_CODE_FACTS) == 1 and builder._POLARS_CODE_HEADER not in described.opening
    every = _start(coded)
    assert every.system.count(POLARS_CODE_FACTS) == 1 and POLARS_CODE_FACTS not in every.opening


def test_how_a_new_source_stays_unwired_goes_with_a_named_source_and_not_with_any_other_step(flow) -> None:
    section = builder.planner_section(builder.SOURCE_SECTION)
    assert "Never emit a follow-up" in section

    with_file = _start(flow, "union", "read")
    assert builder.SOURCE_SECTION not in with_file.system and with_file.opening.count(section) == 1
    without = _start(flow, "union")
    assert builder.SOURCE_SECTION not in without.system and builder.SOURCE_SECTION not in without.opening
    every = _start(flow)
    assert builder.SOURCE_SECTION in every.system and builder.SOURCE_SECTION not in every.opening


def test_a_named_step_the_run_has_a_tool_for_is_not_described_a_second_time(flow: FlowGraph) -> None:
    empty = FlowGraph(flow_settings=flow.flow_settings.model_copy(), name="empty")
    on_empty = _start(empty, "union", "read")
    assert f"{_ADD}read" in {tool.name for tool in on_empty.tools}
    assert describe("union") in on_empty.opening and "### read" not in on_empty.opening
    assert builder.SOURCE_SECTION not in on_empty.opening
    only_whole = _start(empty, "read")
    assert planner_messages.NAMED_STEPS_HEADING not in only_whole.opening

    listed = _start(flow, "union", "read", catalog_offered=[{"id": 3}])
    assert describe("read") in listed.opening
    assert builder.SOURCE_SECTION in listed.system and builder.SOURCE_SECTION not in listed.opening


def test_where_a_table_may_go_is_told_with_a_named_catalog_writer(flow) -> None:
    from flowfile_core.ai.context import catalog_targets

    named = _start(flow, "catalog_writer", catalog_schemas=["General.default"])
    assert describe("catalog_writer") in named.opening and named.opening.count(catalog_targets.HEADING) == 1
    assert catalog_targets.FOR_THE_STAGES in named.opening
    assert catalog_targets.HEADING not in _start(flow, "union", catalog_schemas=["General.default"]).opening


_MENU = "## Catalog tables you can add\n\nThese tables may fit.\n\n- sales (catalog_table_id 3)\n  columns: a (String)"


@pytest.mark.parametrize("steps", [(), ("union",)])
def test_the_bullets_on_adding_a_listed_table_travel_with_the_list_of_tables(flow: FlowGraph, steps) -> None:
    rules = builder.catalog_table_rules()
    heading = planner_messages.TABLE_RULES_HEADING
    general = "Never make up a table or an id."

    listed = _start(flow, *steps, catalog_menu=_MENU, catalog_offered=[{"id": 3}])
    assert listed.opening.index(_MENU) < listed.opening.index(heading) < listed.opening.index("## Goal")
    assert listed.opening.count(rules) == 1 and general in listed.system
    assert all(rule not in listed.system for rule in rules.splitlines())
    assert f"{_ADD}catalog_reader" in {tool.name for tool in listed.tools}

    without = _start(flow, *steps)
    assert heading not in without.opening and "add_catalog_reader" not in without.opening
    assert general in without.system and all(rule not in without.system for rule in rules.splitlines())
    if not steps:
        assert without.system == listed.system


def test_the_staged_machine_gets_the_list_of_tables_without_single_shots_bullets(flow: FlowGraph) -> None:
    session = _named(flow, catalog_menu=_MENU)
    session.surface = "agent_staged"

    opening = planner_messages._build_initial_messages(flow, session)[1].content

    assert _MENU in opening and planner_messages.TABLE_RULES_HEADING not in opening


_FACTS = "Read from the sources themselves.\n`orders`: 8 rows\n  - amount (Float64): 45.0 to 500.0"


def test_what_the_quick_path_read_from_the_sources_opens_the_run_it_handed_over(flow: FlowGraph) -> None:
    from flowfile_core.ai.agents import one_call

    heading = one_call.FACTS_HEADING
    assert heading == "## What the data holds"

    for steps in ((), ("union",)):
        told = _start(flow, *steps, source_facts_text=_FACTS).opening
        assert told.count(heading) == 1 and f"{heading}\n{_FACTS}" in told, steps
        assert told.index(planner_messages.CURRENT_FLOW_HEADING) < told.index(heading) < told.index("## Goal")
        with_heading = _start(flow, *steps, source_facts_text=f"{heading}\n{_FACTS}\n").opening
        assert with_heading.count(heading) == 1 and f"{heading}\n{_FACTS}" in with_heading
        for nothing in ("", "  \n"):
            assert heading not in _start(flow, *steps, source_facts_text=nothing).opening
    assert heading not in _start(flow, "union").opening
    assert sessions.AgentSession.model_fields["source_facts_text"].default == ""


def test_what_the_quick_path_read_is_not_sent_once_a_column_of_the_flow_is_kept_from_ai(flow: FlowGraph) -> None:
    kept = _start(flow, "union", source_facts_text=_FACTS, kept_columns=["amount"]).opening

    assert "## What the data holds" not in kept and "45.0 to 500.0" not in kept


class _Scripted:
    name = model = "fake"
    supports_tools = True
    supports_streaming = False

    def __init__(self, replies: list[Any]) -> None:
        self.replies = replies
        self.seen: list[tuple[str, list[Any]]] = []

    async def chat(self, messages, tools=None, **_kw) -> ChatResponse:  # type: ignore[no-untyped-def]
        self.seen.append((messages[0].content, list(tools or [])))
        reply = self.replies.pop(0)
        calls = reply if isinstance(reply, list) else []
        return ChatResponse(model="fake", content=None if calls else reply, tool_calls=calls, usage=Usage())


def _drive(
    session: sessions.AgentSession, flow: FlowGraph, replies: list[Any]
) -> tuple[list[Any], list[str], _Scripted]:
    """The run's events, its tool replies in order and the provider that saw its calls."""
    provider = _Scripted(replies)

    async def drain() -> list[Any]:
        return [e async for e in run_planner_session(session=session, flow=flow, provider=provider)]

    try:
        events = asyncio.run(drain())
    finally:
        sessions.clear_for_tests()
        diff_module.clear_for_tests()
    return events, [m.content or "" for m in session.messages if m.role == "tool"], provider


def _added(events: list[Any]) -> list[str]:
    [complete] = [e for e in events if e.event == "complete"]
    return [a["node_type"] for a in complete.payload["diff_payload"]["additions"]]


_KEEP_A = {"filter_input": {"mode": "advanced", "advanced_filter": "[name] = 'a'"}}


def test_a_step_the_run_did_not_name_is_described_on_request_and_then_placed(flow: FlowGraph) -> None:
    placed = _call(PLACE_STEP, node_type="filter", settings=_KEEP_A, upstream_node_ids=[1])
    session = _named(flow, "union", max_steps=6)

    events, replies, provider = _drive(session, flow, [[_call(DESCRIBE_STEP, node_type="filter")], [placed], "Staged."])

    assert replies[0].startswith(f"status: applied | {describe('filter')}")
    assert replies[0].count(builder._FORMULA_REFERENCE_HEADER) == 1
    assert _added(events) == ["filter"]
    assert len(provider.seen) == 3 and all(call == provider.seen[0] for call in provider.seen)


def test_a_step_the_run_did_not_name_and_placed_wrong_is_refused_with_its_description_once(flow: FlowGraph) -> None:
    wrong = _call(PLACE_STEP, node_type="filter", settings={"filter_input": "amount > 1"}, upstream_node_ids=[1])
    right = _call(PLACE_STEP, node_type="filter", settings=_KEEP_A, upstream_node_ids=[1])
    session = _named(flow, "union", max_steps=8)

    events, replies, _ = _drive(session, flow, [[wrong], [wrong], [right], "Staged."])

    first, second, third = replies
    assert "status: rejected" in first and describe("filter") in first
    assert first.count(builder._FORMULA_REFERENCE_HEADER) == 1
    assert "status: rejected" in second and "### filter" not in second
    assert builder._FORMULA_REFERENCE_HEADER not in second
    assert "status: staged" in third and _added(events) == ["filter"]


def test_a_refused_formula_in_a_change_to_a_canvas_step_brings_the_formula_functions_once(flow: FlowGraph) -> None:
    basic = {"mode": "basic", "basic_filter": {"field": "name", "operator": "equals", "value": "a"}}
    settings = {"flow_id": _FLOW_ID, "node_id": 2, "depending_on_id": 1, "filter_input": basic}
    flow.add_filter(input_schema.NodeFilter.model_validate(settings))
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 2))
    advanced = {"mode": "advanced", "advanced_filter": "iif([name] = 'a', true, false)"}
    wrong = _call("flowfile.graph.update_node_settings", node_id=2, settings={"filter_input": advanced})
    header = builder._FORMULA_REFERENCE_HEADER

    named = _named(flow, "union", max_steps=6)
    _, (first, second), _ = _drive(named, flow, [[wrong], [wrong], "Nothing changed."])
    assert header not in named.messages[0].content and header not in named.messages[1].content
    assert "refusal: formula_validation" in first and first.count(header) == 1
    assert "refusal: formula_validation" in second and header not in second

    _, (refused,), _ = _drive(_named(flow, max_steps=6), flow, [[wrong], "Nothing changed."])
    assert header not in refused


_DATED = {"function": {"field": {"name": "day", "data_type": "Date"}, "function": "to_date([name], '%d/%m/%Y')"}}


@pytest.mark.parametrize(
    ("step", "settings", "brings"),
    [
        ("formula", _DATED, True),
        ("filter", _KEEP_A, True),
        ("filter", {"filter_input": {"mode": "basic", "basic_filter": {"field": "name", "value": "a"}}}, False),
        ("sort", {"sort_input": [{"column": "name", "how": "asc"}]}, False),
    ],
)
def test_the_first_accepted_step_with_a_formula_brings_the_formula_functions_once(
    flow: FlowGraph, step: str, settings: dict[str, Any], brings: bool
) -> None:
    placed = _call(PLACE_STEP, node_type=step, settings=settings, upstream_node_ids=[1])
    header = builder._FORMULA_REFERENCE_HEADER
    session = _named(flow, "union", max_steps=8)

    events, replies, provider = _drive(session, flow, [[placed], [placed], "Staged."])

    assert header not in session.messages[0].content and header not in session.messages[1].content
    assert all("status: staged" in reply for reply in replies) and _added(events) == [step, step]
    assert [reply.count(header) for reply in replies] == [int(brings), 0]
    assert all(call == provider.seen[0] for call in provider.seen)

    _, (own, _again), _ = _drive(_named(flow, max_steps=8), flow, [[placed], [placed], "Staged."])
    assert header not in own


def test_an_accepted_formula_in_a_change_brings_the_formula_functions_once(flow: FlowGraph) -> None:
    _with(flow, "formula")
    header = builder._FORMULA_REFERENCE_HEADER
    change = _call("flowfile.graph.update_node_settings", node_id=2, settings=_DATED)

    # a formula on the canvas has the functions in the opening message already
    session = _named(flow, "union", max_steps=6)
    _, (changed,), _ = _drive(session, flow, [[change], "Changed."])
    assert "status: staged" in changed and header in session.messages[1].content and header not in changed

    basic = {"mode": "basic", "basic_filter": {"field": "name", "operator": "equals", "value": "a"}}
    base = {"flow_id": _FLOW_ID, "node_id": 3, "depending_on_id": 1, "filter_input": basic}
    flow.delete_node(2)
    flow.add_filter(input_schema.NodeFilter.model_validate(base))
    add_connection(flow, input_schema.NodeConnection.create_from_simple_input(1, 3))
    advanced = _call("flowfile.graph.update_node_settings", node_id=3, settings=_KEEP_A)
    dated = _call(PLACE_STEP, node_type="formula", settings=_DATED, upstream_node_ids=[1])
    session = _named(flow, "union", max_steps=6)
    _, replies, _ = _drive(session, flow, [[advanced, dated], "Changed."])
    assert header not in session.messages[1].content
    assert all("status: staged" in reply for reply in replies) and [r.count(header) for r in replies] == [1, 0]


def test_a_change_with_a_formula_that_is_refused_for_another_reason_brings_the_functions(flow: FlowGraph) -> None:
    gone = _call("flowfile.graph.update_node_settings", node_id=99, settings=_KEEP_A)
    other = _call("flowfile.graph.update_node_settings", node_id=99, settings={"sort_input": []})
    header = builder._FORMULA_REFERENCE_HEADER
    _, replies, _ = _drive(_named(flow, "union", max_steps=8), flow, [[other], [gone], [gone], "Nothing changed."])
    assert all("status: rejected" in reply for reply in replies) and [r.count(header) for r in replies] == [0, 1, 0]


def test_deleting_a_formula_brings_no_formula_functions(flow: FlowGraph) -> None:
    from flowfile_core.ai.agents.planner import loop
    from flowfile_core.ai.tools.executor import ToolExecutionResult

    name = "flowfile.graph.delete_node"
    result = ToolExecutionResult(status="staged", tool_name=name, staged_node_payload={"node_id": 2, "node_type": "formula"})
    assert not loop._wrote_formula(_call(name, node_id=2), result)


def test_a_named_step_placed_wrong_is_refused_without_the_description_the_opening_message_holds(flow) -> None:
    wrong = _call(PLACE_STEP, node_type="filter", settings={"filter_input": "amount > 1"}, upstream_node_ids=[1])
    session = _named(flow, "filter", max_steps=6)

    _, replies, _ = _drive(session, flow, [[wrong], [_call(DESCRIBE_STEP, node_type="filter")], "Nothing staged."])

    refused, asked = replies
    assert "status: rejected" in refused and "### filter" not in refused
    assert builder._FORMULA_REFERENCE_HEADER not in refused
    assert asked == "status: applied | The settings of `filter` are in this conversation already, under `### filter`."
    assert describe("filter") in session.messages[1].content


def test_a_run_that_named_no_step_gets_one_line_for_a_step_it_has_a_tool_for_and_no_second_function_list(flow) -> None:
    asks = [[_call(DESCRIBE_STEP, node_type="filter")], [_call(DESCRIBE_STEP, node_type="gate")]]
    session = _named(flow, max_steps=6)

    _, replies, provider = _drive(session, flow, [*asks, [_call(DESCRIBE_STEP, node_type="gate")], "Nothing staged."])

    own, gate, again = replies
    assert own.startswith("status: applied | `filter` has a tool of its own in this call") and "JSON Schema" not in own
    assert describe("gate") in gate and builder._FORMULA_REFERENCE_HEADER not in gate
    assert again == "status: applied | The settings of `gate` are in this conversation already, under `### gate`."
    assert provider.seen[0][0].count(builder._FORMULA_REFERENCE_HEADER) == 1


def test_a_named_custom_node_is_described_with_its_form_and_its_call_lands_where_it_is_saved(
    flow: FlowGraph, custom: str, monkeypatch
) -> None:
    _installed(monkeypatch, custom)
    start = _start(flow, custom)

    assert _whole(start.tools) == set() and f"### {_ADD}{custom}" not in start.system
    said = describe(custom)
    assert said in start.opening and "`column` (Column): a column name, required" in said
    assert "only while `main.split` is true" in said

    saved = {"settings": {"main": {"column": "name"}}, "upstream_node_ids": [1]}
    form = {"main": {"column": "name"}}
    for given in (form, {"settings": form}, '{"main": {"column": "name"}}'):
        placed = _call(PLACE_STEP, node_type=custom, settings=given, upstream_node_ids=[1], right_input_node_id=None)
        assert as_add(placed).name == f"{_ADD}{custom}" and as_add(placed).arguments == saved


def test_a_custom_node_with_a_tool_of_its_own_arrives_with_its_form_as_its_schema(flow, custom, monkeypatch) -> None:
    _installed(monkeypatch, custom)
    tools = with_menu(build_tool_catalog(surface="agent_complex"), IN_FULL | {custom})

    [tool] = [t for t in tools if t.name == f"{_ADD}{custom}"]
    form = tool.parameters["properties"]["settings"]["properties"]
    assert set(form) == {"main", "groups"} and set(form["main"]["properties"]) == {"column", "mark", "split"}
    assert form["main"]["properties"]["split"]["type"] == "boolean"
    assert "required" in form["main"]["properties"]["column"]["description"]
    assert tool.long_description in describe(custom)
    prompt = builder.assemble_system_prompt("agent_complex", offered=tools)
    assert f"### {_ADD}{custom}" in prompt and "only while `main.split` is true" in prompt

    saved = {"settings": {"main": {"column": "name"}}, "upstream_node_ids": [1]}
    for given in ({"settings": {"main": {"column": "name"}}}, {"settings": '{"main": {"column": "name"}}'}, saved["settings"]):
        call = as_add(_call(tool.name, **given, upstream_node_ids=[1], right_input_node_id=None))
        assert call.name == tool.name and call.arguments == saved


def test_a_form_field_says_what_it_takes_in_the_tools_schema() -> None:
    def select(kind: str, *values: Any) -> Any:
        return SimpleNamespace(
            component_type=kind, options_source="static", options=[SimpleNamespace(value=v) for v in values]
        )

    assert step_menu._field_schema(select("SingleSelect", "a", "b"))["enum"] == ["a", "b"]
    assert "type" not in step_menu._field_schema(select("SingleSelect", 1, 2))
    several = step_menu._field_schema(select("MultiSelect", "a", "b"))
    assert several["type"] == "array" and several["items"] == {"type": "string", "enum": ["a", "b"]}


def test_every_call_of_a_run_that_named_its_steps_gets_the_same_tools_and_system_prompt(flow: FlowGraph) -> None:
    placed = _call(PLACE_STEP, node_type="unique", settings={"unique_input": {"columns": ["name"]}}, upstream_node_ids=[1])
    replies: list[Any] = [[_call(DESCRIBE_STEP, node_type="unique")], [placed], "Staged."]
    seen: list[tuple[str, list[Any]]] = []

    class Provider:
        name = model = "fake"
        supports_tools = True
        supports_streaming = False

        async def chat(self, messages, tools=None, **_kw) -> ChatResponse:  # type: ignore[no-untyped-def]
            seen.append((messages[0].content, list(tools)))
            reply = replies.pop(0)
            calls = reply if isinstance(reply, list) else []
            return ChatResponse(model="fake", content=None if calls else reply, tool_calls=calls, usage=Usage())

    session = _named(flow, "union", max_steps=5)

    async def drain() -> list[Any]:
        return [e async for e in run_planner_session(session=session, flow=flow, provider=Provider())]

    try:
        events = asyncio.run(drain())
    finally:
        sessions.clear_for_tests()
        diff_module.clear_for_tests()

    assert len(seen) == 3 and all(call == seen[0] for call in seen)
    [complete] = [e for e in events if e.event == "complete"]
    assert [a["node_type"] for a in complete.payload["diff_payload"]["additions"]] == ["unique"]
