"""A hub table's Confidential column that a flow reads is named in no prompt of the designer's AI, and with one kept
back no sample row and no error text goes, as for a table of this Flowfile's own catalog.

No object storage is read: the prompts are built from the flow and the hub's facts.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import Callable, Iterator
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi.testclient import TestClient

from flowfile_core import flow_file_handler, main
from flowfile_core.ai import agent_routes, chat_routes, run_failure_routes, sessions
from flowfile_core.ai.agents import live_observation
from flowfile_core.ai.context import builder
from flowfile_core.ai.agents.planner import _build_fill_settings_user_message, _build_pick_upstream_staged_addendum
from flowfile_core.ai.agents.planner.loop import _kept_by_reader
from flowfile_core.ai.data_rule import columns_not_known, flow_kept_columns, kept_columns_of_reader
from flowfile_core.ai.providers.base import ChatResponse, StreamChunk, ToolCall, Usage
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.auth.models import User as PydanticUser
from flowfile_core.catalog.semantic import remote
from flowfile_core.database.connection import get_db_context
from flowfile_core.flowfile.flow_graph import FlowGraph, add_connection
from flowfile_core.flowfile.param_types import FlowParameter
from flowfile_core.hub_client import client, session
from flowfile_core.notebook.runner import install_notebook_runner
from flowfile_core.schemas import input_schema, schemas, transform_schema
from tests.flowfile.conftest import catalog_cleanup
from tests.flowfile.execution import test_hub_tables_e2e as e2e
from tests.hub_client.test_hub_semantic_compute import SemanticHub

store = e2e.store
SECRET = "taxnumberzz"
CELL = "CELLVAL-77123"
_FLOW_ID = 9871


class _Recording:
    """Keeps every message it is sent; answers with ``tool_calls`` once, then with a JSON answer."""

    name = "openai"
    model = "gpt-test"
    supports_tools = True
    supports_streaming = True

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

    async def stream(self, messages: Any, **_kw: Any):
        self.seen.extend(str(m.content or "") for m in messages)
        yield StreamChunk(content_delta="ok", finish_reason="stop")


@pytest.fixture
def api() -> Iterator[TestClient]:
    install_notebook_runner()
    main.app.dependency_overrides[get_current_active_user] = lambda: PydanticUser(id=1, username="local_user")
    try:
        yield TestClient(main.app)
    finally:
        main.app.dependency_overrides.pop(get_current_active_user, None)
        sessions.clear_for_tests()


@pytest.fixture
def hub(serve_fake, store) -> Iterator[SemanticHub]:
    """A served fake hub with ``sales.orders`` (id, amount, taxnumberzz), the last one Confidential; user 1 connected."""
    from glosslayer.ledger import Proposal

    catalog_cleanup()
    fake = SemanticHub()
    fake.url = serve_fake(fake)
    name = f"hub_{uuid.uuid4().hex[:8]}"
    fake.root = fake.seed_catalog(name, storage_uri=f"s3://nowhere/{name}")
    fake.sales = fake.seed_schema(fake.root, "sales")
    fake.grants.update({fake.root["id"]: "use", fake.sales["id"]: "use"})
    columns = [{"name": n, "dtype": t} for n, t in (("id", "Int64"), ("amount", "Int64"), (SECRET, "String"))]
    fake.orders = fake.seed_table(
        fake.sales, "orders", file_path=f"s3://nowhere/{name}/orders", is_remote_storage=True, schema_columns=columns
    )
    kept = Proposal(f"field:{name}.sales.orders/{SECRET}", "confidentiality", "confidential")
    fake.facts.update(fake.answers([kept]))
    tokens = client.sign_in(fake.url, "ana", "s3cret")
    session.save(1, {"hub_url": fake.url, "refresh_token": tokens["refresh_token"], "device_name": "kept"})
    try:
        yield fake
    finally:
        remote.forget(1)
        catalog_cleanup()


def _reads(table: str, parameters: list[FlowParameter] | None = None) -> FlowGraph:
    """A flow for user 1 with a Catalog Reader on the hub's ``table`` as node 1."""
    settings = schemas.FlowSettings(
        flow_id=_FLOW_ID, execution_mode="Performance", execution_location="local", parameters=parameters or []
    )
    graph = FlowGraph(flow_settings=settings, name="reads_the_hub")
    graph.add_catalog_reader(
        input_schema.NodeCatalogReader(
            flow_id=_FLOW_ID, node_id=1, user_id=1, source="hub", catalog_full_table_name=table
        )
    )
    return graph


def _select_renames(graph: FlowGraph) -> None:
    """A Select as node 2 that names the Confidential column and gives it another name."""
    renamed = transform_schema.SelectInput(old_name=SECRET, new_name="tn_renamed")
    kept = transform_schema.SelectInput(old_name="amount")
    graph.add_select(
        input_schema.NodeSelect(flow_id=_FLOW_ID, node_id=2, depending_on_id=1, select_input=[renamed, kept])
    )
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 2))


@pytest.fixture
def opened() -> Iterator[Callable[[FlowGraph], FlowGraph]]:
    """Opens a flow for user 1, closed after the test."""

    def open_(graph: FlowGraph) -> FlowGraph:
        flow_file_handler._flows[_FLOW_ID] = graph
        flow_file_handler._register_user_session(1, _FLOW_ID)
        return graph

    try:
        yield open_
    finally:
        flow_file_handler._flows.pop(_FLOW_ID, None)


@pytest.fixture
def flow(hub, opened) -> FlowGraph:
    """A Catalog Reader on the hub's ``orders`` into a Polars Code step, its schema read."""
    graph = _reads(hub.orders["qualified_name"])
    graph.add_polars_code(
        input_schema.NodePolarsCode(
            flow_id=_FLOW_ID,
            node_id=2,
            depending_on_ids=[1],
            polars_code_input=transform_schema.PolarsCodeInput(polars_code="output_df = input_df"),
        )
    )
    add_connection(graph, input_schema.NodeConnection.create_from_simple_input(1, 2))
    assert SECRET in [c.column_name for c in graph.get_node(1).get_predicted_schema()]
    return opened(graph)


def _seen(api, monkeypatch, place: str) -> list[str]:
    """Every message ``place`` sends about the flow with the person's data switch on."""
    module, path, body, calls = {
        "chat": (chat_routes, "/ai/chat/stream", {"messages": [{"role": "user", "content": "what is this"}]}, []),
        "agent": (
            agent_routes,
            "/ai/agent/start",
            {"prompt": "keep the big ones", "surface": "agent_complex", "session_id": f"kept-{uuid.uuid4().hex[:6]}"},
            [ToolCall(id="t1", name="flowfile.schema.read_node_schema", arguments={"node_id": 1})],
        ),
        "explain": (
            run_failure_routes,
            "/ai/explain_run_failure",
            {"node_id": 2, "error_message": f"ComputeError: could not parse `{CELL}` in column {SECRET}"},
            [],
        ),
    }[place]
    provider = _Recording(calls)
    monkeypatch.setattr(module, "resolve", lambda *_a, **_k: provider)
    answered = api.post(path, json={"provider": "openai", "flow_id": _FLOW_ID, "send_values": True, **body})
    assert answered.status_code == 200, answered.text
    assert any("catalog_reader" in text for text in provider.seen), "the flow's context was sent"
    return provider.seen


@pytest.mark.parametrize("place", ["chat", "agent", "explain"])
def test_a_confidential_column_of_a_hub_table_and_its_rows_go_to_no_model(api, flow, monkeypatch, place):
    rows = [{"id": 1, "amount": 10, SECRET: CELL}]
    monkeypatch.setattr(builder, "_safe_get_sample_data", lambda node, n: rows if node.node_id == 1 else None)

    seen = _seen(api, monkeypatch, place)

    assert not [text for text in seen if SECRET in text or CELL in text]


@pytest.mark.parametrize("how", ["down", "no_facts", "unlisted"])
def test_every_column_is_kept_when_the_hub_table_cannot_be_read(hub, flow, how):
    if how == "down":
        hub.down = True
    elif how == "no_facts":
        hub.facts.clear()
    else:
        hub.tables.clear()

    assert flow_kept_columns(flow, 1) >= {"id", "amount", SECRET}


def test_every_column_is_kept_without_a_person_and_for_one_not_connected(flow):
    assert flow_kept_columns(flow) >= {"id", "amount", SECRET}
    assert flow_kept_columns(flow, 2) >= {"id", "amount", SECRET}


@pytest.mark.parametrize("place", ["chat", "agent", "explain"])
def test_a_later_steps_settings_name_no_column_of_a_hub_table_that_was_never_read(
    api, hub, opened, monkeypatch, place
):
    hub.down = True
    graph = opened(_reads(hub.orders["qualified_name"]))
    _select_renames(graph)

    seen = _seen(api, monkeypatch, place)

    assert not [text for text in seen if SECRET in text or "tn_renamed" in text or CELL in text]


@pytest.mark.parametrize("default, kept", [("orders", {SECRET, "tn_renamed"}), ("gone", None)])
def test_a_table_named_with_a_parameter_is_kept_by_the_facts_of_the_table_it_names(
    api, hub, opened, monkeypatch, default, kept
):
    table = hub.orders["qualified_name"].replace(".orders", ".${tbl}")
    graph = opened(_reads(table, [FlowParameter(name="tbl", default_value=default)]))
    _select_renames(graph)

    if kept is not None:
        assert flow_kept_columns(graph, 1) == kept
    assert not [text for text in _seen(api, monkeypatch, "chat") if SECRET in text or "tn_renamed" in text]


def test_a_hub_table_with_nothing_confidential_keeps_nothing(hub, flow):
    hub.facts.update(hub.answers())

    assert flow_kept_columns(flow, 1) == frozenset()


def _said(content: str) -> SimpleNamespace:
    return SimpleNamespace(role="assistant", content=content, values=False)


def _chat(session: SimpleNamespace, flow: Any, *turns: SimpleNamespace) -> list[str]:
    with get_db_context() as db:
        return [turn.content for turn in asyncio.run(agent_routes._chat_for(db, session, flow, turns))]


def _session(hub) -> SimpleNamespace:
    """An agent session of user 1 that was given the hub's ``orders``."""
    return SimpleNamespace(
        user_id=1, catalog_table_ids=[-hub.orders["id"]], catalog_offered=[], send_values=True, chat_values=False
    )


def test_a_reader_a_change_adds_keeps_the_hub_tables_confidential_column_as_the_person_reads_it(hub, flow):
    settings = {"flow_id": _FLOW_ID, "node_id": 5, "source": "hub", "catalog_full_table_name": hub.orders["qualified_name"]}
    staged = SimpleNamespace(status="staged", staged_node_payload={"node_type": "catalog_reader", "settings": settings})
    on_canvas = SimpleNamespace(status="applied", staged_node_payload=None, node_id=1)

    assert kept_columns_of_reader(settings, 1) == {SECRET}
    assert columns_not_known(kept_columns_of_reader(settings)), "without a person the table is kept whole"
    assert _kept_by_reader(flow, staged, 1) == {SECRET}
    assert _kept_by_reader(flow, on_canvas, 1) == {SECRET}


def test_an_earlier_reply_that_names_a_hub_tables_confidential_column_goes_to_no_model(hub):
    nothing_open = SimpleNamespace(nodes=[])
    turns = _said(f"The {SECRET} column is text."), _said("The amount column is a number.")

    assert _chat(_session(hub), nothing_open, *turns) == ["The amount column is a number."]

    hub.facts.clear()
    remote.forget(1)
    assert _chat(_session(hub), nothing_open, *turns) == [], "its columns are not known, so no reply goes"


def _kept_whole(hub, how: str) -> None:
    """The hub's ``orders`` kept from AI as a whole: marked so on the table, or with facts that cannot be read."""
    from glosslayer.ledger import Proposal

    hub.facts.clear()
    if how == "marked":
        name = hub.orders["qualified_name"]
        hub.facts.update(hub.answers([Proposal(f"dataset:{name}", "confidentiality", "confidential")]))
    remote.forget(1)


@pytest.mark.parametrize("how", ["marked", "no_facts"])
@pytest.mark.parametrize("call", ["add", "update"])
def test_the_reply_on_a_staged_reader_of_a_table_kept_whole_names_none_of_its_columns(
    api, hub, opened, monkeypatch, call, how
):
    columns = [{"name": "plain_col", "dtype": "Int64"}]
    path = f"s3://nowhere/{hub.root['name']}/plain"
    plain = hub.seed_table(hub.sales, "plain", file_path=path, is_remote_storage=True, schema_columns=columns)
    if call == "add":
        settings = schemas.FlowSettings(flow_id=_FLOW_ID, execution_mode="Performance", execution_location="local")
        opened(FlowGraph(flow_settings=settings, name="empty"))
    else:
        graph = opened(_reads(plain["qualified_name"]))
        monkeypatch.setattr(remote, "withheld_columns", _plain_is_open(remote.withheld_columns, plain))
        assert flow_kept_columns(graph, 1) == frozenset()
    _kept_whole(hub, how)
    reads = {"source": "hub", "catalog_full_table_name": hub.orders["qualified_name"], "catalog_table_id": None}
    tool, arguments = {
        "add": ("flowfile.graph.add_catalog_reader", reads),
        "update": ("flowfile.graph.update_node_settings", {"node_id": 1, "node_type": "catalog_reader", "settings": reads}),
    }[call]
    provider = _Recording([ToolCall(id="t1", name=tool, arguments=arguments)])
    monkeypatch.setattr(agent_routes, "resolve", lambda *_a, **_k: provider)

    answered = api.post(
        "/ai/agent/start",
        json={
            "provider": "openai",
            "flow_id": _FLOW_ID,
            "send_values": True,
            "prompt": "read the orders",
            "surface": "agent_complex",
        },
    )

    assert "event: tool_call_staged" in answered.text or "event: tool_call_warned" in answered.text, answered.text
    replies = [text for text in provider.seen if text.startswith("status: ")]
    assert replies and "predicted columns: <kept back>, <kept back>, <kept back>" in replies[0]
    assert SECRET not in replies[0] and "amount" not in replies[0]


def _plain_is_open(asked: Callable[..., Any], plain: dict[str, Any]) -> Callable[..., Any]:
    """The hub's facts as they are, less that ``plain`` keeps nothing back."""
    return lambda user_id, name: set() if name == plain["qualified_name"] else asked(user_id, name)


class _InTurns(_Recording):
    """Answers with one batch of ``turns`` per call; ``texts`` are the tool replies it read."""

    def __init__(self, turns: list[list[ToolCall]]) -> None:
        super().__init__()
        self.turns = turns

    async def chat(self, messages: Any, **kw: Any) -> ChatResponse:
        self.tool_calls = self.turns.pop(0) if self.turns else []
        return await super().chat(messages, **kw)

    @property
    def replies(self) -> list[str]:
        return list(dict.fromkeys(text for text in self.seen if text.startswith("status: ")))


def _runs(api, opened, monkeypatch, *calls: tuple[str, dict[str, Any]]) -> tuple[_InTurns, str]:
    """An agent run on an empty flow of user 1 that makes ``calls``, one per turn."""
    settings = schemas.FlowSettings(flow_id=_FLOW_ID, execution_mode="Performance", execution_location="local")
    opened(FlowGraph(flow_settings=settings, name="empty"))
    turns = [[ToolCall(id=f"t{i}", name=f"flowfile.{name}", arguments=given)] for i, (name, given) in enumerate(calls)]
    provider = _InTurns(turns)
    monkeypatch.setattr(agent_routes, "resolve", lambda *_a, **_k: provider)
    body = {"provider": "openai", "flow_id": _FLOW_ID, "prompt": "pair the orders", "surface": "agent_complex"}
    answered = api.post("/ai/agent/start", json={**body, "send_values": True})
    assert "event: complete" in answered.text and "event: tool_call_rejected" not in answered.text, answered.text
    return provider, answered.text


def _orders(hub, node_id: int) -> tuple[str, dict[str, Any]]:
    table = hub.orders["qualified_name"]
    return "graph.add_catalog_reader", {"node_id": node_id, "source": "hub", "catalog_full_table_name": table}


def _pairs(node_id: int, left: int, right: int) -> tuple[str, dict[str, Any]]:
    sides = {"left_select": {"renames": []}, "right_select": {"renames": []}}
    wired = {"upstream_node_ids": [left], "right_input_node_id": right}
    return "graph.add_cross_join", {"node_id": node_id, **wired, "cross_join_input": sides}


@pytest.mark.parametrize("kept", ["whole", "one column"])
def test_a_name_a_staged_step_derives_from_a_kept_column_goes_to_no_model(api, hub, opened, monkeypatch, kept):
    if kept == "whole":
        _kept_whole(hub, "marked")
    counted = [{"old_name": "id", "agg": "groupby"}, {"old_name": "tn_renamed", "agg": "n_unique"}]
    renames = [{"old_name": SECRET, "new_name": "tn_renamed"}, {"old_name": f"{SECRET}_right"}]

    provider, _ = _runs(
        api,
        opened,
        monkeypatch,
        _orders(hub, 1),
        _orders(hub, 2),
        _pairs(3, 1, 2),
        ("schema.read_node_schema", {"node_id": 3}),
        ("graph.add_select", {"node_id": 4, "upstream_node_ids": [3], "select_input": renames}),
        (
            "graph.add_dynamic_rename",
            {"node_id": 5, "upstream_node_ids": [4], "dynamic_rename_input": {"rename_mode": "prefix", "prefix": "new"}},
        ),
        ("graph.add_record_id", {"node_id": 6, "upstream_node_ids": [5], "record_id_input": {"output_column_name": "n"}}),
        ("graph.add_group_by", {"node_id": 7, "upstream_node_ids": [4], "groupby_input": {"agg_cols": counted}}),
    )

    crossed = {"whole": ["<kept back>"] * 6}.get(
        kept, ["id", "amount", "<kept back>", "id_right", "amount_right", "<kept back>"]
    )
    assert len(provider.replies) >= 8
    assert f"predicted columns: {', '.join(crossed)} |" in provider.replies[2]
    told = [text for text in provider.seen if SECRET in text or "tn_renamed" in text]
    assert told == []
    if kept == "whole":
        assert not [text for text in provider.replies if "amount" in text]


def test_a_run_that_goes_on_still_keeps_what_its_staged_steps_read_and_derive(api, hub, opened, monkeypatch):
    """Every follow-up and resume sets the session's kept columns from the canvas alone."""
    provider, answered = _runs(
        api,
        opened,
        monkeypatch,
        _orders(hub, 1),
        _orders(hub, 2),
        _pairs(3, 1, 2),
    )
    started = json.loads(answered.split("event: complete\n", 1)[1].split("data: ", 1)[1].split("\n", 1)[0])
    kept = sessions.get_session(started["session_id"])
    kept.picked_upstream_ids = [3]
    flow = flow_file_handler.get_flow(_FLOW_ID, 1)
    listed = _build_pick_upstream_staged_addendum(kept), _build_fill_settings_user_message(kept, flow)
    assert all("- id_right: Int64" in text and SECRET not in text for text in listed)
    kept.status, kept.kept_columns = "paused_user_action", []
    sessions.register_session(kept)
    provider.turns = [[ToolCall(id="n1", name="flowfile.schema.read_node_schema", arguments={"node_id": 3})]]
    provider.seen.clear()

    resumed = api.post(f"/ai/agent/{kept.session_id}/resume", json={"action": "continue", "send_values": True})

    assert resumed.status_code == 200, resumed.text
    assert "id_right" in provider.replies[-1] and not [text for text in provider.seen if SECRET in text]


@pytest.mark.parametrize("kept, columns, back", [("whole", 0, 3), ("one column", 2, 1)])
def test_the_record_of_a_run_on_an_empty_canvas_lists_the_hub_table_a_staged_reader_named_the_columns_of(
    api, hub, opened, monkeypatch, kept, columns, back
):
    if kept == "whole":
        _kept_whole(hub, "marked")

    _, answered = _runs(api, opened, monkeypatch, _orders(hub, 1))

    closing = json.loads(answered.split("event: complete\n", 1)[1].split("data: ", 1)[1].split("\n", 1)[0])
    [table] = closing["sent"]["sources"]
    assert closing["sent"]["level"] == "structure"
    assert (table["name"], table["kind"]) == (hub.orders["qualified_name"], "table")
    assert (table["columns"], table["columns_kept_back"], table["rows_sampled"]) == (columns, back, 0)


@pytest.mark.parametrize("kept", ["whole", "one column"])
def test_what_live_reads_after_a_step_ran_names_no_kept_column_under_the_name_the_step_gave_it(
    api, hub, opened, monkeypatch, kept
):
    """A Rename columns step's columns are known once it has run, so only what Live reads then can name them."""
    if kept == "whole":
        _kept_whole(hub, "marked")
    opened(_reads(hub.orders["qualified_name"]))
    renamed = [{"name": f"new{name}", "data_type": "String"} for name in ("id", "amount", SECRET)]

    async def ran(flow: Any, node_id: int) -> live_observation.ObservationResult:
        return live_observation.ObservationResult(True, node_id, "dynamic_rename", output_schema=renamed)

    monkeypatch.setattr(live_observation, "observe_after_apply", ran)
    given = {"upstream_node_ids": [1], "dynamic_rename_input": {"rename_mode": "prefix", "prefix": "new"}}
    provider = _InTurns([[ToolCall(id="t1", name="flowfile.graph.add_dynamic_rename", arguments=given)]])
    monkeypatch.setattr(agent_routes, "resolve", lambda *_a, **_k: provider)
    body = {"provider": "openai", "flow_id": _FLOW_ID, "prompt": "put new before each name", "surface": "agent_live"}

    answered = api.post("/ai/agent/start", json={**body, "send_values": True})

    assert "event: tool_call_applied" in answered.text, answered.text
    [read] = [text for text in provider.seen if "Output schema:" in text]
    assert f"new{SECRET}" not in read and read.count("- <kept back>: String") == (3 if kept == "whole" else 1)
    assert ("- newid: String" in read) is (kept == "one column")
