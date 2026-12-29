"""The canvas agent is told the few catalog tables a request may need, adds a Read from Catalog step for one of them,
and records what it offered and chose; the executor refuses no reader for its table."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterator
from typing import Any

import polars as pl
import pytest
from fastapi.testclient import TestClient

from flowfile_core import flow_file_handler, main
from flowfile_core.ai import agent_routes, diff, record, sessions
from flowfile_core.ai.context.catalog import agent_menu
from flowfile_core.ai.place_record import type_name
from flowfile_core.ai.providers.base import ChatResponse, ToolCall, Usage
from flowfile_core.ai.tools import InsertionContext, execute_tool_call
from flowfile_core.ai.tools.executor.handlers import add as add_handler
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.auth.models import User as PydanticUser
from flowfile_core.database.connection import get_db_context
from flowfile_core.flowfile.flow_data_engine.flow_file_column.main import FlowfileColumn
from flowfile_core.flowfile.flow_graph import FlowGraph
from flowfile_core.schemas import input_schema, schemas
from tests.semantic.world import add_table, build_world, drop_world, say

_FLOW_ID = 9861
_USER = PydanticUser(id=1, username="local_user")
_HEADING = "## Catalog tables you can add"


class _Scripted:
    """A tool-calling provider whose replies are scripted; it keeps every call's messages."""

    name = "openai"
    model = "gpt-6-luna"
    supports_tools = True
    supports_streaming = False

    def __init__(self, replies: list[Any]) -> None:
        self.replies = list(replies)
        self.calls: list[list[Any]] = []

    async def chat(self, messages, tools=None, **_kw) -> ChatResponse:  # type: ignore[no-untyped-def]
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


@pytest.fixture
def world() -> Iterator[Any]:
    built = build_world(owner_id=_USER.id)
    try:
        yield built
    finally:
        drop_world(built)


def _customers_flow(world: Any) -> FlowGraph:
    settings = schemas.FlowSettings(
        flow_id=_FLOW_ID, execution_mode="Performance", execution_location="local", path="/tmp/test_agent_tables"
    )
    graph = FlowGraph(flow_settings=settings, name="customers")
    graph.add_catalog_reader(
        input_schema.NodeCatalogReader(
            flow_id=_FLOW_ID,
            node_id=1,
            catalog_table_id=world.customers_id,
            catalog_table_name="customers",
            catalog_namespace_id=world.crm_id,
        )
    )
    return graph


@pytest.fixture
def opened(world: Any) -> Iterator[FlowGraph]:
    sessions.clear_for_tests()
    diff.clear_for_tests()
    flow = _customers_flow(world)
    flow_file_handler._flows[_FLOW_ID] = flow
    flow_file_handler._register_user_session(_USER.id, _FLOW_ID)
    main.app.dependency_overrides[get_current_active_user] = lambda: _USER
    try:
        yield flow
    finally:
        main.app.dependency_overrides.pop(get_current_active_user, None)
        flow_file_handler._flows.pop(_FLOW_ID, None)
        flow_file_handler._unregister_user_session(_USER.id, _FLOW_ID)
        sessions.clear_for_tests()
        diff.clear_for_tests()


def _events(text: str) -> list[tuple[str, dict[str, Any]]]:
    events = []
    for block in text.split("\n\n"):
        lines = block.splitlines()
        names = [line[len("event: ") :] for line in lines if line.startswith("event: ")]
        data = "".join(line[len("data: ") :] for line in lines if line.startswith("data: "))
        if names and data:
            events.append((names[0], json.loads(data)))
    return events


def _join(left: int, right: int) -> ToolCall:
    return ToolCall(
        id="j",
        name="flowfile.graph.add_join",
        arguments={
            "depending_on_ids": [left, right],
            "join_input": {
                "join_mapping": [{"left_col": "customer_id", "right_col": "customer_id"}],
                "left_select": {"renames": [{"old_name": "customer_id"}, {"old_name": "segment"}]},
                "right_select": {"renames": [{"old_name": "customer_id"}, {"old_name": "plan"}]},
                "how": "left",
            },
        },
    )


def test_single_shot_full_is_told_the_tables_it_may_add_and_stages_a_read_and_a_join_on_one(
    opened, world, monkeypatch
):
    accounts = add_table(
        world, world.crm_id, "accounts", pl.DataFrame({"customer_id": [10, 11], "plan": ["a", "b"]}), _USER.id
    )
    say(world.field("orders", "card_number"), "confidentiality", "restricted")
    reader = ToolCall(id="r", name="flowfile.graph.add_catalog_reader", arguments={"catalog_table_id": accounts})
    provider = _Scripted([[reader], [_join(1, 2)], "Joined the accounts."])
    monkeypatch.setattr(agent_routes, "resolve", lambda *_a, **_kw: provider)

    response = TestClient(main.app).post(
        "/ai/agent/start",
        json={"flow_id": _FLOW_ID, "prompt": "join with orders and accounts", "surface": "agent_complex"},
    )

    assert response.status_code == 200, response.text
    events = _events(response.text)
    first = provider.calls[0][1].content
    menu = first[first.index(_HEADING) : first.index("## Goal")]
    assert f"{world.catalog}.crm.accounts (catalog_table_id {accounts})" in menu
    assert "orders" not in menu and "customers" not in menu
    assert not [m for call in provider.calls for m in call if "card_number" in str(m.content or "")]
    assert not [payload for name, payload in events if name == "tool_call_rejected"], events
    [complete] = [payload for name, payload in events if name == "complete"]
    additions = {a["node_type"]: a for a in complete["diff_payload"]["additions"]}
    assert additions["catalog_reader"]["settings"]["catalog_table_id"] == accounts
    assert additions["catalog_reader"]["settings"]["catalog_full_table_name"] == f"{world.catalog}.crm.accounts"
    assert additions["join"]["insertion_context"]["right_input_node_id"] == additions["catalog_reader"]["settings"][
        "node_id"
    ]
    [offered] = [s for s in complete["sent"]["sources"] if s.get("offered")]
    assert offered["id"] == accounts and offered["chosen"] is True


def _add_reader(flow: FlowGraph, **settings: Any):
    return execute_tool_call(
        flow_id=flow.flow_id,
        tool_name="flowfile.graph.add_catalog_reader",
        tool_args={"flow_id": flow.flow_id, "node_id": 7, **settings},
        insertion_context=InsertionContext(upstream_node_ids=[]),
        session_id="catalog-tables",
        user_id=_USER.id,
        mode="stage",
        flow=flow,
    )


def test_the_executor_names_the_table_of_a_reader_added_by_id_and_refuses_none(opened, world):
    say(world.field("orders", "card_number"), "confidentiality", "restricted")

    kept = _add_reader(opened, catalog_table_id=world.orders_id)
    by_id = _add_reader(opened, catalog_table_id=world.customers_id)

    assert kept.status == "staged", kept.refusal_detail
    assert kept.staged_node_payload["settings"]["catalog_full_table_name"] is None
    assert by_id.status == "staged", by_id.refusal_detail
    settings = by_id.staged_node_payload["settings"]
    assert settings["catalog_full_table_name"] == f"{world.catalog}.crm.customers"
    assert settings["catalog_namespace_id"] == world.crm_id


def _menu_on_a_server(opened, user, question: str, table_ids=None) -> sessions.AgentSession:
    session = sessions.AgentSession(
        flow_id=_FLOW_ID,
        user_id=user.id,
        user_prompt=question,
        provider_name="openai",
        snapshot=sessions.capture_graph_snapshot(opened),
    )
    with get_db_context() as db:
        asyncio.run(agent_routes._take_catalog_menu(db, session, user, question, table_ids=table_ids))
    return session


def test_where_sharing_is_on_the_tables_a_person_may_read_are_listed(opened, world, monkeypatch):
    monkeypatch.setenv("FLOWFILE_MODE", "docker")

    found = _menu_on_a_server(opened, _USER, "join with orders")
    named = _menu_on_a_server(opened, _USER, "do it", table_ids=[world.orders_id])

    assert _HEADING in found.catalog_menu and world.key("orders") in found.catalog_menu
    assert [t["id"] for t in named.catalog_offered] == [world.orders_id]


def test_where_sharing_is_on_another_persons_table_is_not_listed_even_when_named(opened, world, monkeypatch):
    monkeypatch.setenv("FLOWFILE_MODE", "docker")
    stranger = PydanticUser(id=10**9, username="stranger")

    found = _menu_on_a_server(opened, stranger, "join with orders")
    named = _menu_on_a_server(opened, stranger, "do it", table_ids=[world.orders_id])

    for session in (found, named):
        assert world.key("orders") not in (session.catalog_menu or "")
        assert world.orders_id not in [t.get("id") for t in session.catalog_offered]


def test_only_a_named_table_lists_more_than_twelve_columns(world):
    wide = pl.DataFrame({f"col_{i:02d}": [i] for i in range(20)})
    found_id = add_table(world, world.sales_id, "wide_found", wide, _USER.id)
    named_id = add_table(world, world.sales_id, "wide_named", wide, _USER.id)

    with get_db_context() as db:
        menu = agent_menu(db, _USER, "what is in wide_found?", flow_id=_FLOW_ID, table_ids=[named_id])

    listed = {t["id"]: t for t in menu.tables}
    assert (len(listed[named_id]["columns"]), listed[named_id]["more"]) == (20, 0)
    assert (len(listed[found_id]["columns"]), listed[found_id]["more"]) == (12, 8)


def test_the_tables_a_request_is_known_to_be_about_stop_the_search(world):
    """Attached tables and tables the request names itself are the known sources: with any, nothing else is listed.
    Only a request whose source is unknown gets the tables found for its words."""
    lines = add_table(world, world.sales_id, "order_lines", pl.DataFrame({"order_id": [1], "qty": [2]}), _USER.id)
    regions = add_table(
        world, world.sales_id, "sales_by_region", pl.DataFrame({"region": ["n"], "total": [1.0]}), _USER.id
    )
    unknown = "clean it and total the lines per region"
    names_two = f"join {world.catalog}.sales.order_lines with customers per region"

    with get_db_context() as db:
        found = agent_menu(db, _USER, unknown, flow_id=_FLOW_ID)
        attached = agent_menu(db, _USER, unknown, flow_id=_FLOW_ID, table_ids=[world.customers_id])
        named = agent_menu(db, _USER, names_two, flow_id=_FLOW_ID)
        both = agent_menu(db, _USER, names_two, flow_id=_FLOW_ID, table_ids=[regions])
        gone = agent_menu(db, _USER, unknown, flow_id=_FLOW_ID, table_ids=[987_654_321])

    assert {lines, regions} <= {t["id"] for t in found.tables}
    assert [t["id"] for t in gone.tables] == [t["id"] for t in found.tables]
    assert [t["id"] for t in attached.tables] == [world.customers_id]
    assert {t["id"] for t in named.tables} == {lines, world.customers_id}
    assert {t["id"] for t in both.tables} == {lines, world.customers_id, regions}


def test_the_list_opens_with_what_its_tables_are_to_the_flow(world):
    with get_db_context() as db:
        empty = agent_menu(db, _USER, "clean it", flow_id=_FLOW_ID, table_ids=[world.customers_id])
        steps = agent_menu(db, _USER, "clean it", flow_id=_FLOW_ID, table_ids=[world.customers_id], named_only=True)

    assert "This flow reads no data yet" in empty.text and "not read by this flow yet" not in empty.text
    assert "it is the step the rest of the flow reads from" in empty.text
    assert "not read by this flow yet" in steps.text
    assert "Add one only when the request needs data this flow does not hold" in steps.text
    for menu in (empty, steps):
        assert menu.text.startswith(_HEADING)
        assert 'flowfile.graph.add_catalog_reader with the settings {"catalog_table_id": <its id>}' in menu.text
        assert "Names and column types only; no rows were read." in menu.text


def test_table_ids_keep_positive_ids_once_and_no_more_than_a_run_offers():
    body = agent_routes.AgentStartRequest(
        flow_id=1, prompt="do it", provider="openai", table_ids=[3, 3, -1, True, "a", 4, 5, 6, 7, 8, 9]
    )

    assert body.table_ids == [3, 4, 5, 6, 7, 8]
    assert agent_routes.AgentStartRequest(flow_id=1, prompt="do it", provider="openai", table_ids="3").table_ids is None


def test_agent_start_on_empty_flow_offers_pinned_table_ids_with_wide_columns_and_respects_withheld(
    world, monkeypatch
):
    sessions.clear_for_tests()
    diff.clear_for_tests()
    empty_id = 9862
    wide_cols = {f"col_{i}": [i] for i in range(20)}
    wide_cols["sale_dollars"] = ["$12.50"]
    wide_id = add_table(world, world.sales_id, "wide_sales", pl.DataFrame(wide_cols), _USER.id)
    say(world.field("orders", "card_number"), "confidentiality", "restricted")
    empty = FlowGraph(
        flow_settings=schemas.FlowSettings(
            flow_id=empty_id, execution_mode="Performance", execution_location="local", path="/tmp/test_agent_empty"
        ),
        name="draft",
    )
    flow_file_handler._flows[empty_id] = empty
    flow_file_handler._register_user_session(_USER.id, empty_id)
    main.app.dependency_overrides[get_current_active_user] = lambda: _USER
    try:
        reader = ToolCall(id="r", name="flowfile.graph.add_catalog_reader", arguments={"catalog_table_id": wide_id})
        provider = _Scripted([[reader], "Added reader."])
        monkeypatch.setattr(agent_routes, "resolve", lambda *_a, **_kw: provider)

        response = TestClient(main.app).post(
            "/ai/agent/start",
            json={
                "flow_id": empty_id,
                "prompt": "Built in flow",
                "asked": "Built in flow",
                "surface": "agent_complex",
                "table_ids": [wide_id, world.orders_id],
            },
        )
        assert response.status_code == 200, response.text
        first = provider.calls[0][1].content
        menu = first[first.index(_HEADING) : first.index("## Goal")]
        # Pinned table is offered even though "Built in flow" names no table, and columns past 12 are visible.
        assert f"{world.catalog}.sales.wide_sales (catalog_table_id {wide_id})" in menu
        assert "sale_dollars (String)" in menu
        # A pinned table with a restricted column is still excluded.
        assert "orders" not in menu and "card_number" not in menu
        events = _events(response.text)
        [complete] = [payload for name, payload in events if name == "complete"]
        [addition] = complete["diff_payload"]["additions"]
        assert addition["node_type"] == "catalog_reader"
        assert addition["settings"]["catalog_table_id"] == wide_id
    finally:
        main.app.dependency_overrides.pop(get_current_active_user, None)
        flow_file_handler._flows.pop(empty_id, None)
        flow_file_handler._unregister_user_session(_USER.id, empty_id)
        sessions.clear_for_tests()
        diff.clear_for_tests()


def test_pinned_table_ids_carry_samples_only_for_pinned_tables_and_count_rows_sampled(world, monkeypatch):
    """A new-flow build with ``table_ids`` and ``send_values=True`` sends sample values for the pinned table only
    (never for other offered tables), counts them in ``rows_sampled``, and marks ``sent.level == "values"``."""
    from flowfile_core.ai.agents.planner.messages import _build_fill_settings_user_message
    from flowfile_core.ai.context import catalog_samples

    catalog_samples.clear_cache()
    sessions.clear_for_tests()
    diff.clear_for_tests()
    empty_id = 9863
    pinned_id = add_table(
        world,
        world.sales_id,
        "liquor_sales_raw",
        pl.DataFrame(
            {
                "Date": ["11/20/2015", "11/21/2015"],
                "Sale (Dollars)": ["$162.84", "$45.10"],
            }
        ),
        _USER.id,
    )
    other_id = add_table(
        world,
        world.sales_id,
        "liquor_other",
        pl.DataFrame({"secret_col": ["OTHER_TABLE_VALUE_99"]}),
        _USER.id,
    )
    empty = FlowGraph(
        flow_settings=schemas.FlowSettings(
            flow_id=empty_id, execution_mode="Performance", execution_location="local", path="/tmp/test_agent_samples"
        ),
        name="draft",
    )
    flow_file_handler._flows[empty_id] = empty
    flow_file_handler._register_user_session(_USER.id, empty_id)
    main.app.dependency_overrides[get_current_active_user] = lambda: _USER
    try:
        # Unit check on agent_menu: pinned gets samples, other offered table does not, kept flow column suppresses all.
        with get_db_context() as db:
            with_vals = agent_menu(
                db, _USER, "convert liquor_other", flow_id=empty_id, table_ids=[pinned_id], send_values=True
            )
            without_vals = agent_menu(
                db, _USER, "convert liquor_other", flow_id=empty_id, table_ids=[pinned_id], send_values=False
            )
            with_kept = agent_menu(
                db,
                _USER,
                "convert liquor_other",
                flow_id=empty_id,
                kept=["some_secret"],
                table_ids=[pinned_id],
                send_values=True,
            )
        assert "11/20/2015" in with_vals.text and "$162.84" in with_vals.text
        assert "OTHER_TABLE_VALUE_99" not in with_vals.text
        by_id = {t["id"]: t for t in with_vals.tables}
        assert by_id[pinned_id]["rows_sampled"] == 2
        assert "rows_sampled" not in by_id[other_id]
        assert "11/20/2015" not in without_vals.text
        assert "11/20/2015" not in with_kept.text

        # End-to-end /ai/agent/start on empty flow with send_values=True carries samples and counts rows_sampled.
        reader = ToolCall(id="r", name="flowfile.graph.add_catalog_reader", arguments={"catalog_table_id": pinned_id})
        preview = ToolCall(id="p", name="flowfile.schema.read_node_preview", arguments={"node_id": 1, "n_rows": 1})
        schema = ToolCall(id="s", name="flowfile.schema.read_node_schema", arguments={"node_id": 1})
        provider = _Scripted([[reader], [preview], [schema], "Added reader."])
        monkeypatch.setattr(agent_routes, "resolve", lambda *_a, **_kw: provider)

        response = TestClient(main.app).post(
            "/ai/agent/start",
            json={
                "flow_id": empty_id,
                "prompt": "Convert Date and Sale (Dollars)",
                "asked": "Convert Date and Sale (Dollars)",
                "surface": "agent_complex",
                "table_ids": [pinned_id],
                "send_values": True,
            },
        )
        assert response.status_code == 200, response.text
        first = provider.calls[0][1].content
        assert "11/20/2015" in first and "$162.84" in first
        events = _events(response.text)
        [complete] = [payload for name, payload in events if name == "complete"]
        assert not any(name == "tool_call_rejected" for name, _ in events)
        assert not complete["stopped_early"]
        assert empty.get_node(1) is None and complete["op_count"] == 1
        replies = {m.tool_call_id: m.content for m in provider.calls[-1] if m.role == "tool"}
        assert "11/20/2015" in replies["p"] and "$162.84" in replies["p"]
        assert "11/21/2015" not in replies["p"] and "OTHER_TABLE_VALUE_99" not in replies["p"]
        assert "Date" in replies["s"] and "11/20/2015" not in replies["s"]
        assert complete["sent"]["level"] == "values"
        [pinned_src] = [s for s in complete["sent"]["sources"] if s.get("id") == pinned_id]
        assert pinned_src["rows_sampled"] == 2 and pinned_src["chosen"] is True

        # Staged fill_settings also carries the pinned reader's sample values for a staged catalog_reader upstream.
        sess = sessions.get_session(complete["session_id"], user_id=_USER.id)
        assert sess is not None
        sess.picked_upstream_ids = [complete["diff_payload"]["additions"][0]["settings"]["node_id"]]
        fill_msg = _build_fill_settings_user_message(sess, empty)
        assert fill_msg is not None and "11/20/2015" in fill_msg and "$162.84" in fill_msg
    finally:
        catalog_samples.clear_cache()
        main.app.dependency_overrides.pop(get_current_active_user, None)
        flow_file_handler._flows.pop(empty_id, None)
        flow_file_handler._unregister_user_session(_USER.id, empty_id)
        sessions.clear_for_tests()
        diff.clear_for_tests()


def test_virtual_table_is_offered_to_agent_staged_without_running_producer_and_respects_withheld(
    opened, world, monkeypatch
):
    from flowfile_core.ai import node_policy
    from flowfile_core.database.models import CatalogTable, CatalogTableReadLink, FlowRegistration
    from flowfile_core.flowfile.flow_graph import catalog_resolution

    with get_db_context() as db:
        clean_view = CatalogTable(
            name="biggest-sales-city",
            namespace_id=world.sales_id,
            owner_id=_USER.id,
            storage_format="delta",
            schema_json=json.dumps([{"name": "City", "dtype": "String"}, {"name": "total_sales", "dtype": "Float64"}]),
            table_type="virtual",
            column_count=2,
        )
        # producer flow reads orders (which gets a restricted column below)
        producer = FlowRegistration(
            name="restricted_orders_producer",
            flow_path="/tmp/restricted_orders_producer.yaml",
            namespace_id=world.sales_id,
            owner_id=_USER.id,
        )
        db.add_all([clean_view, producer])
        db.flush()
        db.add(CatalogTableReadLink(table_id=world.orders_id, registration_id=producer.id))
        from_restricted_source = CatalogTable(
            name="orders_city_summary",
            namespace_id=world.sales_id,
            owner_id=_USER.id,
            storage_format="delta",
            schema_json=json.dumps([{"name": "region", "dtype": "String"}, {"name": "total", "dtype": "Float64"}]),
            table_type="virtual",
            producer_registration_id=producer.id,
            column_count=2,
        )
        with_restricted_col = CatalogTable(
            name="unlinked_card_view",
            namespace_id=world.sales_id,
            owner_id=_USER.id,
            storage_format="delta",
            schema_json=json.dumps([{"name": "card_number", "dtype": "String"}, {"name": "total", "dtype": "Float64"}]),
            table_type="virtual",
            column_count=2,
        )
        sql_from_restricted = CatalogTable(
            name="sql_orders_view",
            namespace_id=world.sales_id,
            owner_id=_USER.id,
            storage_format="delta",
            schema_json=json.dumps([{"name": "region", "dtype": "String"}]),
            table_type="virtual",
            sql_query="SELECT region FROM orders",
            column_count=1,
        )
        db.add_all([from_restricted_source, with_restricted_col, sql_from_restricted])
        db.commit()
        clean_id = clean_view.id
        blocked_ids = (from_restricted_source.id, with_restricted_col.id, sql_from_restricted.id)
        producer_id = producer.id

    say(world.field("orders", "card_number"), "confidentiality", "restricted")
    try:
        # Never execute a virtual table during staging, menu building, or schema prediction.
        from flowfile_core.flowfile.flow_graph.builders import catalog as catalog_builder

        def _fail_resolve(*_a, **_kw):
            raise AssertionError("virtual table producer must not run during AI staging")

        monkeypatch.setattr(catalog_resolution, "_resolve_virtual_table", _fail_resolve)
        monkeypatch.setattr(catalog_builder, "_resolve_virtual_table", _fail_resolve)

        with get_db_context() as db:
            menu = agent_menu(
                db,
                _USER,
                "Add biggest-sales-city orders_city_summary unlinked_card_view sql_orders_view",
                flow_id=_FLOW_ID,
                table_ids=[clean_id, *blocked_ids],
                send_values=True,
                named_only=True,
            )

        listed_ids = {t["id"] for t in menu.tables}
        assert clean_id in listed_ids
        assert not (listed_ids & set(blocked_ids))
        [clean_entry] = [t for t in menu.tables if t["id"] == clean_id]
        assert clean_entry["virtual"] is True
        assert "rows_sampled" not in clean_entry and "samples" not in clean_entry
        assert f"{world.catalog}.sales.biggest-sales-city (catalog_table_id {clean_id}, virtual table)" in menu.text
        assert "City (String), total_sales (Float64)" in menu.text

        # catalog_read_check defaults to physical-only (for preview readers) and admits clean virtuals with virtual=True
        clean_reader = input_schema.NodeCatalogReader(flow_id=_FLOW_ID, node_id=7, catalog_table_id=clean_id)
        assert node_policy.catalog_read_check(clean_reader, _USER.id) is None
        pinned_clean = node_policy.catalog_read_check(clean_reader, _USER.id, virtual=True)
        assert pinned_clean is not None
        assert pinned_clean.catalog_full_table_name == f"{world.catalog}.sales.biggest-sales-city"
        for blocked_id in blocked_ids:
            blocked_reader = input_schema.NodeCatalogReader(flow_id=_FLOW_ID, node_id=7, catalog_table_id=blocked_id)
            assert node_policy.catalog_read_check(blocked_reader, _USER.id, virtual=True) is None

        # End-to-end agent_complex run stages the virtual reader with its full name and predicted columns.
        reader_call = ToolCall(
            id="r", name="flowfile.graph.add_catalog_reader", arguments={"catalog_table_id": clean_id}
        )
        provider = _Scripted([[reader_call], "Added biggest-sales-city."])
        monkeypatch.setattr(agent_routes, "resolve", lambda *_a, **_kw: provider)

        response = TestClient(main.app).post(
            "/ai/agent/start",
            json={
                "flow_id": _FLOW_ID,
                "prompt": "This is not biggest-sales-city, add biggest-sales-city",
                "surface": "agent_complex",
            },
        )
        assert response.status_code == 200, response.text
        events = _events(response.text)
        assert not [p for name, p in events if name == "tool_call_rejected"], events
        [complete] = [p for name, p in events if name == "complete"]
        [addition] = complete["diff_payload"]["additions"]
        assert addition["node_type"] == "catalog_reader"
        assert addition["settings"]["catalog_table_id"] == clean_id
        assert addition["settings"]["catalog_full_table_name"] == f"{world.catalog}.sales.biggest-sales-city"
        assert addition["settings"]["catalog_table_name"] == "biggest-sales-city"
        # Tool reply carried the virtual table's predicted columns without running its producer.
        tool_replies = [m.content for m in provider.calls[-1] if m.role == "tool"]
        assert any("City" in r and "total_sales" in r for r in tool_replies)
        [src] = [s for s in complete["sent"]["sources"] if s.get("id") == clean_id]
        assert src["chosen"] is True and src["virtual"] is True
    finally:
        with get_db_context() as db:
            db.query(CatalogTableReadLink).filter(CatalogTableReadLink.registration_id == producer_id).delete()
            db.query(CatalogTable).filter(CatalogTable.id.in_([clean_id, *blocked_ids])).delete()
            db.query(FlowRegistration).filter(FlowRegistration.id == producer_id).delete()
            db.commit()


_EMPTY_ID = 9863


def _on_an_empty_canvas(monkeypatch, *calls: tuple[str, dict[str, Any]], **body: Any) -> tuple[list[str], dict[str, Any]]:
    """The tool replies and the closing event of a run that makes ``calls``, one per turn, on a flow without steps."""
    settings = schemas.FlowSettings(flow_id=_EMPTY_ID, execution_mode="Performance", execution_location="local")
    flow_file_handler._flows[_EMPTY_ID] = FlowGraph(flow_settings=settings, name="draft")
    flow_file_handler._register_user_session(_USER.id, _EMPTY_ID)
    turns = [[ToolCall(id=f"c{i}", name=f"flowfile.{name}", arguments=a)] for i, (name, a) in enumerate(calls)]
    provider = _Scripted([*turns, "Done."])
    monkeypatch.setattr(agent_routes, "resolve", lambda *_a, **_kw: provider)
    asked = {"flow_id": _EMPTY_ID, "prompt": "do the thing", "surface": "agent_complex", "provider": "openai", **body}
    try:
        response = TestClient(main.app).post("/ai/agent/start", json=asked)
    finally:
        flow_file_handler._flows.pop(_EMPTY_ID, None)
        flow_file_handler._unregister_user_session(_USER.id, _EMPTY_ID)
    events = _events(response.text)
    assert not [payload for name, payload in events if name == "tool_call_rejected"], events
    [complete] = [payload for name, payload in events if name == "complete"]
    return [str(m.content) for m in provider.calls[-1] if m.role == "tool"], complete


@pytest.mark.parametrize("send_values", [True, False])
def test_the_record_names_a_table_added_by_id_whose_reply_told_columns_and_kept_one_back(
    opened, world, monkeypatch, send_values
):
    """The step holds the table's id alone, since its table keeps a column from AI."""
    say(world.field("orders", "card_number"), "confidentiality", "restricted")
    reads = ("graph.add_catalog_reader", {"catalog_table_id": world.orders_id})

    [reply], complete = _on_an_empty_canvas(monkeypatch, reads, send_values=send_values)

    assert "order_id" in reply and "card_number" not in reply
    [addition] = complete["diff_payload"]["additions"]
    assert addition["settings"]["catalog_full_table_name"] is None
    told = len(addition["predicted_output_schema"]) - 1
    [table] = complete["sent"]["sources"]
    assert complete["sent"]["level"] == "structure"
    assert (table["name"], table["kind"], table["id"]) == (f"{world.catalog}.sales.orders", "table", world.orders_id)
    assert (table["columns"], table["columns_kept_back"], table["rows_sampled"]) == (told, 1, 0)
    assert table["chosen"] is True
    kept = record.read(_USER.id, complete["record_id"])["sent"]
    assert (kept["level"], kept["sources"]) == ("structure", [table])


def _reads_columns(monkeypatch, node_type: str, names: tuple[str, ...]) -> None:
    """``node_type``'s columns as its source would answer them; nothing is connected to."""
    real = add_handler.predict_schema_checked

    def predicted(kind: str, *args: Any, **kwargs: Any) -> Any:
        if kind == node_type:
            return [FlowfileColumn.from_input(name, "String") for name in names], None
        return real(kind, *args, **kwargs)

    monkeypatch.setattr(add_handler, "predict_schema_checked", predicted)


_BANK = {"connection_mode": "reference", "database_connection_name": "bank", "query_mode": "query"}
_QUERY = {"database_settings": {**_BANK, "query": "SELECT iban, holder FROM accounts WHERE holder = 'CELLVAL-9'"}}
_TYPED = {"raw_data_format": {"columns": [{"name": "rate", "data_type": "Double"}], "data": [[1.5]]}}


@pytest.mark.parametrize(
    ("node_type", "settings", "names"),
    [("database_reader", _QUERY, ("iban", "holder")), ("manual_input", _TYPED, ("rate",))],
)
def test_the_record_lists_a_staged_source_of_any_kind_whose_columns_a_reply_told(
    opened, monkeypatch, node_type, settings, names
):
    _reads_columns(monkeypatch, node_type, names)

    [reply], complete = _on_an_empty_canvas(monkeypatch, (f"graph.add_{node_type}", settings), send_values=False)

    assert f"predicted columns: {', '.join(names)}" in reply
    sent = complete["sent"]
    assert (sent["level"], len(sent["sources"])) == ("structure", 1)
    [source] = sent["sources"]
    assert (source["name"], source["kind"], source["columns"]) == (type_name(node_type), "node", len(names))
    assert "CELLVAL-9" not in json.dumps(sent)


def test_the_record_lists_no_staged_source_whose_columns_no_reply_told(opened, monkeypatch):
    _reads_columns(monkeypatch, "database_reader", ())

    _, complete = _on_an_empty_canvas(monkeypatch, ("graph.add_database_reader", _QUERY))

    assert (complete["sent"]["level"], complete["sent"]["sources"]) == ("nothing", [])


def test_two_staged_sources_of_one_kind_are_two_entries_and_a_step_below_them_is_none(opened, monkeypatch):
    _reads_columns(monkeypatch, "database_reader", ("iban", "holder"))
    sort = {"node_id": 3, "upstream_node_ids": [1], "sort_input": [{"column": "iban", "how": "asc"}]}

    _, complete = _on_an_empty_canvas(
        monkeypatch,
        ("graph.add_database_reader", {"node_id": 1, **_QUERY}),
        ("graph.add_database_reader", {"node_id": 2, **_QUERY}),
        ("graph.add_sort", sort),
        ("schema.read_node_schema", {"node_id": 1}),
    )

    name = type_name("database_reader")
    assert [(s["name"], s["columns"]) for s in complete["sent"]["sources"]] == [(name, 2), (name, 2)]


def test_a_staged_source_is_listed_beside_the_flow_that_already_has_steps(opened, monkeypatch):
    _reads_columns(monkeypatch, "database_reader", ("iban", "holder"))
    reads = ToolCall(id="r", name="flowfile.graph.add_database_reader", arguments=_QUERY)
    monkeypatch.setattr(agent_routes, "resolve", lambda *_a, **_kw: _Scripted([[reads], "Done."]))

    asked = {"flow_id": _FLOW_ID, "prompt": "do the thing", "surface": "agent_complex", "provider": "openai"}
    events = _events(TestClient(main.app).post("/ai/agent/start", json=asked).text)

    [complete] = [payload for name, payload in events if name == "complete"]
    listed = [(s["name"], s["kind"], s["columns"]) for s in complete["sent"]["sources"]]
    assert listed[0][1] == "flow" and (type_name("database_reader"), "node", 2) in listed
