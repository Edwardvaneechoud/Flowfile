"""The chat reads the catalog when the request says so, and when it says nothing only with no flow and nothing on the
page: the tables the person may read that fit the question, with their accepted descriptions and accepted metrics,
never a column kept from AI by name, description or metric, within its caps, and the reply's full table names marked
chosen in what was sent. Every reply the chat writes is told what Flowfile has and where. The tables the chat was just
about go right before the newest question, one source each also when the catalog lists them (then counted among those
it looked through), else given as a page's tables are, never as tables the chat looked through or chose, and marked
named only when the reply names them in full, alone or before one of their columns.
A table the person named in an earlier message reaches the catalog's list; one a reply named does not. Every table the
person may read is named under its schema, one kept back whole left out; a table the question names is listed with its
columns however old; a table only named there that a reply names in full becomes a chosen source.
The names keep to their caps; a name holding more words of the question comes first; with a flow open the other tables
of its schemas take turns with the search's hits.
The registered flows the person may use are named under their schema and the few that fit the question, by their name
and the summary of their description, are listed with that summary and what they read and write, a kept-back column's
name in a flow's name masked; a reply names a flow between backticks or quotes, which marks it chosen, also one only
named on a ``flows:`` line.
A virtual table is listed and marked as one, under its schema and with its columns, never a column whose name is kept
back in another table; its producer flow is said to write it, a reply naming it gets a source marked virtual, and the
finder's candidates leave it out."""

from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from fastapi.testclient import TestClient

from flowfile_core import flow_file_handler, main
from flowfile_core.ai import chat_routes
from flowfile_core.ai.context import catalog as catalog_context
from flowfile_core.ai.providers.base import StreamChunk
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.auth.models import User as PydanticUser
from flowfile_core.catalog.semantic import host
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import AssistantTask, CatalogTable, CatalogTableReadLink, FlowRegistration
from flowfile_core.flowfile.flow_graph import FlowGraph
from flowfile_core.schemas import input_schema, schemas
from flowfile_core.schemas.flow_description import flow_summary
from tests.semantic.world import add_table, build_world, drop_world, say

FLOW_ID = 9_741


class _Recording:
    model = "gpt-test"
    supports_tools = True
    supports_streaming = True

    def __init__(self, name: str = "openai", reply: str = "ok") -> None:
        self.name = name
        self.reply = reply
        self.seen: list[str] = []

    def stream(self, messages: Any, **_kw: Any):
        self.seen = [m.content or "" for m in messages]

        async def chunks():
            yield StreamChunk(content_delta=self.reply)
            yield StreamChunk(finish_reason="stop")

        return chunks()


@pytest.fixture
def client() -> Iterator[TestClient]:
    main.app.dependency_overrides[get_current_active_user] = lambda: PydanticUser(id=1, username="local_user")
    try:
        yield TestClient(main.app)
    finally:
        main.app.dependency_overrides.pop(get_current_active_user, None)


@pytest.fixture
def world():
    built = build_world(owner_id=1)
    try:
        yield built
    finally:
        drop_world(built)


@pytest.fixture
def open_flow() -> Iterator[int]:
    flow = FlowGraph(
        flow_settings=schemas.FlowSettings(
            flow_id=FLOW_ID, execution_mode="Performance", execution_location="local", path="/tmp/chat_catalog_flow"
        ),
        name="chat_catalog_flow",
    )
    columns = [input_schema.MinimalFieldInfo(name="order_id", data_type="Integer")]
    flow.add_manual_input(
        input_schema.NodeManualInput(
            flow_id=FLOW_ID, node_id=1, raw_data_format=input_schema.RawData(columns=columns, data=[[1, 2]])
        )
    )
    flow_file_handler._flows[FLOW_ID] = flow
    flow_file_handler._register_user_session(1, FLOW_ID)
    try:
        yield FLOW_ID
    finally:
        flow_file_handler._flows.pop(FLOW_ID, None)


def _body(question: str, **extra: Any) -> dict[str, Any]:
    return {"provider": "openai", "messages": [{"role": "user", "content": question}], **extra}


def _chat(client: TestClient, question: str, **extra: Any) -> dict[str, Any]:
    response = client.post("/ai/chat/stream", json=_body(question, **extra))
    assert response.status_code == 200, response.text
    return json.loads(response.text.split("event: done\ndata: ", 1)[1].split("\n", 1)[0])


def _messages(client: TestClient, question: str, **extra: Any) -> list[dict[str, Any]]:
    response = client.post("/ai/chat/preview", json=_body(question, **extra))
    assert response.status_code == 200, response.text
    return response.json()["messages"]


def _block(messages: list[dict[str, Any]]) -> str | None:
    return next((m["content"] for m in messages if m["content"].startswith("## The catalog")), None)


def _metric(world, name: str, expression: str, description: str | None = None, *, accept: bool = True) -> None:
    """A metric of the orders table, accepted, or only proposed (queued for review even on a solo desktop)."""
    from glosslayer_flowfile import actor_for

    subject = f"metric:{world.key('orders')}/{name}"
    facts = {"expression": {"sql": expression}, **({"description": description} if description else {})}
    for attribute, value in facts.items():
        if accept:
            say(subject, attribute, value)
        else:
            from glosslayer.ledger import Proposal

            view = host.host().embedded.view(user_id=1, admin=True)
            view.propose_many([Proposal(subject, attribute, value)], source=str(actor_for(1)), auto_accept=False)


def test_the_chat_reads_the_tables_with_their_accepted_descriptions_and_metrics_and_nothing_kept_from_ai(
    client, world, monkeypatch
):
    provider = _Recording()
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: provider)
    say(world.field("orders", "card_number"), "confidentiality", "restricted")
    say(world.dataset("orders"), "description", "One row per order, keyed by card_number")
    say(world.dataset("customers"), "description", "One row per customer")
    _metric(world, "order_total", "SUM(amount)", "The total of all orders")
    _metric(world, "cards_seen", "COUNT(card_number)", "Cards used")
    _metric(world, "big_orders", "SUM(amount)", "Orders above the card_number ceiling")
    _metric(world, "draft_total", "SUM(amount)", "Waiting for review", accept=False)

    done = _chat(client, f"What data do we have about {world.catalog}?", catalog=True)

    block = _block([{"content": text} for text in provider.seen])
    assert block is not None
    assert f"- {world.key('customers')}: One row per customer\n" in block
    assert f"- {world.key('orders')}\n" in block and "1 column kept back from AI." in block
    assert "order_total: The total of all orders" in block and "big_orders" in block
    assert "ceiling" not in block and "cards_seen" not in block and "draft_total" not in block
    assert "card_number" not in "\n".join(provider.seen)
    listed = {s["name"]: s for s in done["sent"]["sources"]}
    assert listed[world.key("orders")]["id"] == world.orders_id and listed[world.key("orders")]["offered"] is True
    assert listed[world.key("customers")]["id"] == world.customers_id
    assert listed[world.key("orders")]["columns_kept_back"] == 1 and listed[world.key("orders")]["rows_sampled"] == 0
    assert done["sent"]["level"] == "structure"
    assert {"order_total", "big_orders"} <= set(done["sent"]["facts"]["metrics"])
    assert done["sent"]["facts"]["kept_back"] == 3


def _listed(block: str) -> list[str]:
    section = block.split("Tables that may fit the question", 1)[1]
    return [line for line in section.splitlines() if line.startswith("- ")]


def test_the_block_keeps_to_its_caps_and_says_how_many_more_with_smaller_ones_on_device(client, world, monkeypatch):
    add_table(world, world.sales_id, "wide", pl.DataFrame({f"c{i:02d}": [i] for i in range(15)}), owner_id=1)
    for i in range(4):
        add_table(world, world.crm_id, f"extra_{i}", pl.DataFrame({"id": [i]}), owner_id=1)
    for i in range(10):
        _metric(world, f"m{i:02d}", "SUM(amount)")
    sales_first = {"name": "catalog", "refs": [{"kind": "namespace", "id": world.sales_id}]}

    blocks = {}
    for name in ("openai", "local"):
        monkeypatch.setattr(chat_routes, "resolve", lambda *_a, _n=name, **_k: _Recording(_n))
        block = _block(_messages(client, "Which tables are there?", catalog=True, page=sales_first))
        blocks[name] = block.replace(world.catalog, "cat")  # its random name can hold "m03" or "c12" by chance

    assert "c11 (Int64), … (3 more)" in blocks["openai"] and "c12" not in blocks["openai"]
    assert "m07; … (2 more)" in blocks["openai"] and "m08" not in blocks["openai"]
    assert len(_listed(blocks["openai"])) >= 7
    assert "c05 (Int64), … (9 more)" in blocks["local"] and "c06" not in blocks["local"]
    assert "m02; … (7 more)" in blocks["local"] and "m03" not in blocks["local"]
    assert len(_listed(blocks["local"])) == 6


def test_said_or_not_the_chat_reads_the_catalog_only_where_it_should(client, world, open_flow, monkeypatch):
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: _Recording())
    question = f"What data do we have about {world.catalog}?"
    on_page = {"name": "catalog", "refs": [{"kind": "table", "id": world.orders_id}]}

    assert _block(_messages(client, question)) is not None
    assert _block(_messages(client, question, catalog=False)) is None
    assert _block(_messages(client, question, flow_id=open_flow)) is None
    assert _block(_messages(client, question, page=on_page)) is None
    assert _block(_messages(client, question, flow_id=open_flow, catalog=True)) is not None


def test_only_the_tables_a_reply_names_in_full_are_marked_chosen_and_the_record_keeps_the_marks(
    client, world, monkeypatch
):
    add_table(world, world.sales_id, "orders_by_day", pl.DataFrame({"day": [1], "orders": [2]}), owner_id=1)
    reply = f"Your orders are in `{world.key('orders')}`, one row per order."
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: _Recording(reply=reply))

    done = _chat(client, f"What data do we have about {world.catalog} orders?", catalog=True)

    chosen = [s["name"] for s in done["sent"]["sources"] if s.get("chosen")]
    assert chosen == [world.key("orders")]
    assert f"{world.catalog}.sales.orders_by_day" in [s["name"] for s in done["sent"]["sources"]]
    with get_db_context() as db:
        row = db.query(AssistantTask).filter(AssistantTask.task_uuid == done["record_id"]).one()
        kept = json.loads(row.state_json)["sent"]["sources"]
    assert [s["name"] for s in kept if s.get("chosen")] == [world.key("orders")]


def test_the_tables_the_chat_was_about_go_right_before_the_newest_question_and_are_one_source(
    client, world, monkeypatch
):
    provider = _Recording()
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: provider)
    body = {
        "provider": "openai",
        "messages": [
            {"role": "user", "content": f"What data is there about {world.catalog} orders?"},
            {"role": "assistant", "content": f"`{world.key('orders')}` holds one row per order."},
            {"role": "user", "content": "How do those sources align?"},
        ],
        "follow_tables": [world.orders_id],
    }

    response = client.post("/ai/chat/stream", json=body)
    assert response.status_code == 200, response.text
    done = json.loads(response.text.split("event: done\ndata: ", 1)[1].split("\n", 1)[0])

    *_, catalog, follow, newest = provider.seen
    assert newest == "How do those sources align?"
    assert follow.startswith("## The tables this chat is about")
    assert f"Table {world.key('orders')}" in follow and "region (String)" in follow
    assert catalog.startswith("## The catalog") and f"- {world.key('orders')}" in catalog
    assert "# The tables this chat is about" in provider.seen[0]
    orders = [s for s in done["sent"]["sources"] if s.get("id") == world.orders_id]
    assert len(orders) == 1 and orders[0]["kind"] == "table"
    # listed by the catalog too, so counted among the tables it looked through
    assert orders[0]["followed"] is True and orders[0]["offered"] is True


def test_the_tables_the_chat_was_about_go_as_given_never_as_looked_through_or_chosen(client, world, monkeypatch):
    reply = f"`{world.key('orders')}` has one row per order, with a `customers` count per region."
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: _Recording(reply=reply))

    done = _chat(client, "How do those align?", catalog=False, follow_tables=[world.orders_id, world.customers_id])

    sources = done["sent"]["sources"]
    assert {s["id"] for s in sources} == {world.orders_id, world.customers_id}
    assert not any(s.get("offered") or s.get("chosen") for s in sources)


def test_of_the_tables_the_chat_was_about_only_the_one_a_reply_names_in_full_is_marked_named(
    client, world, monkeypatch
):
    reply = f"`{world.key('orders')}` has one row per order; the customers table has none."
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: _Recording(reply=reply))

    follow = [world.orders_id, world.customers_id]
    done = _chat(client, "How many orders are there?", catalog=True, follow_tables=follow)

    followed = {s["id"]: s for s in done["sent"]["sources"] if s.get("followed")}
    assert set(followed) == {world.orders_id, world.customers_id}
    assert followed[world.orders_id].get("named") is True
    assert "named" not in followed[world.customers_id]


def test_a_reply_that_writes_a_column_of_a_table_in_full_names_the_table(client, world, monkeypatch):
    reply = f"They join on `{world.key('orders')}.customer_id` = `{world.key('customers')}.customer_id`."
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: _Recording(reply=reply))

    follow = [world.orders_id, world.customers_id]
    done = _chat(client, "How do those align?", catalog=False, follow_tables=follow)

    named = {s["id"] for s in done["sent"]["sources"] if s.get("followed") and s.get("named")}
    assert named == {world.orders_id, world.customers_id}


def test_a_table_the_person_named_earlier_reaches_the_catalog_list_and_one_a_reply_named_does_not(
    client, world, monkeypatch
):
    # a newer table, so with two places on the list the orders table is not among the newest
    add_table(world, world.crm_id, "visits", pl.DataFrame({"visit_id": [1], "page": ["home"]}), owner_id=1)
    monkeypatch.setattr(catalog_context, "MAX_TABLES", 2)
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: _Recording())
    orders = world.key("orders")

    def listed(earlier: dict[str, str]) -> list[str]:
        messages = [earlier, {"role": "user", "content": "how many records join"}]
        response = client.post("/ai/chat/preview", json={"provider": "openai", "catalog": True, "messages": messages})
        assert response.status_code == 200, response.text
        return [line[2:].split(": ")[0] for line in _listed(_block(response.json()["messages"]))]

    assert orders not in listed({"role": "assistant", "content": f"What is in {orders}?"})
    assert orders in listed({"role": "user", "content": f"What is in {orders}?"})


def _section(block: str, catalog: str) -> str:
    """The overview lines of one catalog, after its own line."""
    return block.split(f"Catalog {catalog}", 1)[1].split("\n\n", 1)[0].split("\nCatalog ", 1)[0]


def test_the_block_names_every_table_the_person_may_read_beside_those_it_details(client, world, monkeypatch):
    add_table(world, world.sales_id, "returns", pl.DataFrame({"return_id": [1]}), owner_id=1)
    add_table(world, world.sales_id, "secret_ledger", pl.DataFrame({"entry": [1]}), owner_id=1)
    add_table(world, world.crm_id, "visits", pl.DataFrame({"visit_id": [1]}), owner_id=1)
    say(f"dataset:{world.catalog}.sales.secret_ledger", "confidentiality", "restricted")
    # one table detailed; every schema of the test database listed
    for cap, value in (("MAX_TABLES", 1), ("MAX_SCHEMAS", 10_000), ("MAX_NAME_CHARS", 10_000)):
        monkeypatch.setattr(catalog_context, cap, value)
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: _Recording())

    block = _block(_messages(client, "Which tables are there?", catalog=True))

    section = _section(block, world.catalog)
    assert "\n- sales (3 tables)\n  tables: orders, returns\n" in section
    assert section.endswith("\n- crm (2 tables)\n  tables: customers, visits")
    assert "secret_ledger" not in block and "kept back from AI and not listed." in block


def test_the_names_keep_to_a_cap_per_schema_and_one_of_characters_in_all_and_say_how_many_more(
    client, world, monkeypatch
):
    add_table(world, world.sales_id, "returns", pl.DataFrame({"return_id": [1]}), owner_id=1)
    add_table(world, world.crm_id, "visits", pl.DataFrame({"visit_id": [1]}), owner_id=1)
    monkeypatch.setattr(catalog_context, "MAX_SCHEMAS", 10_000)
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: _Recording())

    def section(per_schema: int, chars: int) -> str:
        monkeypatch.setattr(catalog_context, "MAX_NAMES_PER_SCHEMA", per_schema)
        monkeypatch.setattr(catalog_context, "MAX_NAME_CHARS", chars)
        return _section(_block(_messages(client, "Which tables are there?", catalog=True)), world.catalog)

    assert section(1, 10_000).endswith(
        "\n- crm (2 tables)\n  tables: customers, … (1 more)\n- sales (2 tables)\n  tables: orders, … (1 more)"
    )
    assert section(10_000, 0).endswith(
        "\n- crm (2 tables)\n  tables: … (2 more)\n- sales (2 tables)\n  tables: … (2 more)"
    )


def test_with_more_tables_than_the_list_holds_an_old_table_the_question_names_is_listed_with_its_columns(
    client, world, monkeypatch
):
    add_table(world, world.sales_id, "part", pl.DataFrame({"p_partkey": [1], "p_name": ["bolt"]}), owner_id=1)
    add_table(world, world.sales_id, "partsupp", pl.DataFrame({"ps_partkey": [1], "ps_availqty": [5]}), owner_id=1)
    monkeypatch.setattr(catalog_context, "MAX_TABLES", 1)
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: _Recording())

    block = _block(_messages(client, "What parts are available?", catalog=True))

    assert _listed(block) == [f"- {world.catalog}.sales.part"]
    assert "p_partkey (Int64), p_name (String)" in block


def test_a_reply_naming_a_table_named_only_on_a_tables_line_in_full_gets_it_as_a_chosen_source(
    client, world, monkeypatch
):
    add_table(world, world.crm_id, "visits", pl.DataFrame({"visit_id": [1]}), owner_id=1)
    for cap, value in (("MAX_TABLES", 1), ("MAX_SCHEMAS", 10_000), ("MAX_NAME_CHARS", 10_000)):
        monkeypatch.setattr(catalog_context, cap, value)
    reply = f"Orders are in `{world.key('orders')}`; visits in `{world.catalog}.crm.visits`."
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: _Recording(reply=reply))

    done = _chat(client, "What visits are there?", catalog=True)

    sources = {s["name"]: s for s in done["sent"]["sources"]}
    assert sources[f"{world.catalog}.crm.visits"]["chosen"] is True
    orders = sources[world.key("orders")]
    assert orders["id"] == world.orders_id and orders["chosen"] is True and orders["offered"] is True
    assert orders["columns"] == 0 and world.key("customers") not in sources


def test_a_table_whose_name_holds_more_words_of_the_question_comes_first_and_a_plural_is_folded():
    words = catalog_context._question_words("Which categories are in sales_by_region?")
    names = ["orders", "region_codes", "sales", "category", "sales_by_region", "region"]

    ranked = sorted(names, key=lambda name: catalog_context._name_rank(name, words))

    assert ranked == ["sales_by_region", "sales", "category", "region", "region_codes", "orders"]


def test_with_a_flow_open_the_other_tables_of_its_schemas_take_turns_with_the_search_hits(client, world, monkeypatch):
    add_table(world, world.sales_id, "returns", pl.DataFrame({"return_id": [1]}), owner_id=1)
    add_table(world, world.sales_id, "refunds", pl.DataFrame({"refund_id": [1]}), owner_id=1)
    # the newest table, which neither the flow's schema nor the search gives
    add_table(world, world.crm_id, "visits", pl.DataFrame({"visit_id": [1]}), owner_id=1)
    monkeypatch.setattr(catalog_context, "MAX_TABLES", 3)
    provider = _Recording()
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: provider)
    flow_id = flow_file_handler.add_flow(user_id=1, persist=False)
    try:
        flow = flow_file_handler.get_flow(flow_id, 1)
        reader = input_schema.NodeCatalogReader(flow_id=flow_id, node_id=1, catalog_full_table_name=world.key("orders"))
        flow.add_catalog_reader(reader)

        done = _chat(client, "Which segments are there?", catalog=True, flow_id=flow_id)
    finally:
        flow_file_handler.delete_flow(flow_id, 1)

    offered = [s["name"] for s in done["sent"]["sources"] if s.get("offered")]
    assert offered == [world.key("orders"), world.key("customers"), f"{world.catalog}.sales.refunds"]
    assert [s["name"] for s in done["sent"]["sources"] if s.get("near")] == [world.key("orders")]
    block = _block([{"content": text} for text in provider.seen])
    assert "the open flow reads take turns with those the search finds" in block


def test_every_reply_the_chat_writes_is_told_what_flowfile_has_and_where(client, open_flow, monkeypatch):
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: _Recording())

    for extra in ({}, {"flow_id": open_flow}, {"flow_id": open_flow, "chat_mode": "auto_agent"}):
        system = _messages(client, "Can I build a dashboard?", **extra)[0]["content"]
        assert "# What Flowfile has and where" in system, extra
        assert "cannot parse, cast, or" in system, extra
        assert "at most **3 filters**" in system, extra
        assert "markdown blockquote" in system, extra


def test_a_table_name_is_read_in_words_whatever_separates_them() -> None:
    """``liquor-sales`` names the same words as ``liquor_sales``: a hyphen or a space is no part of a word."""
    from flowfile_core.ai.context.catalog import _name_rank

    words = {"liquor", "sale"}
    assert _name_rank("liquor_sales", words) == (-2, False)
    assert _name_rank("liquor-sales", words) == (-2, False)
    assert _name_rank("Liquor Sales 2015", words) == (-2, True)
    assert _name_rank("big-excel", words) == (0, True)


def _columns_line(block: str, qualified_name: str) -> str:
    """The ``columns:`` line immediately following ``- <qualified_name>`` in a catalog block."""
    lines = block.splitlines()
    for i, line in enumerate(lines):
        if line == f"- {qualified_name}" or line.startswith(f"- {qualified_name}: "):
            return lines[i + 1]
    raise AssertionError(f"{qualified_name!r} not listed in block:\n{block}")


def test_first_three_name_matched_tables_list_up_to_forty_columns_while_fourth_search_and_local_keep_caps(
    client, world, monkeypatch
):
    wide20 = pl.DataFrame({f"c{i:02d}": [i] for i in range(20)})
    wide45 = pl.DataFrame({f"c{i:02d}": [i] for i in range(45)})
    # Four name matches with distinct _name_rank keys, plus one search-only table.
    add_table(world, world.sales_id, "liquor_archive", wide20, owner_id=1)
    add_table(world, world.sales_id, "liquor", wide20, owner_id=1)
    add_table(world, world.sales_id, "liquor_retail", wide20, owner_id=1)
    add_table(world, world.sales_id, "liquor_retail_wholesale", wide45, owner_id=1)
    add_table(world, world.crm_id, "beverage_ledger", pl.DataFrame({f"s{i:02d}": [i] for i in range(20)}), owner_id=1)
    say(f"dataset:{world.catalog}.crm.beverage_ledger", "description", "Archived liquor retail wholesale inventory")

    blocks = {}
    for name in ("openai", "local"):
        monkeypatch.setattr(chat_routes, "resolve", lambda *_a, _n=name, **_k: _Recording(_n))
        blocks[name] = _block(_messages(client, "What liquor retail wholesale data do we have?", catalog=True))

    cloud = blocks["openai"]
    first = _columns_line(cloud, f"{world.catalog}.sales.liquor_retail_wholesale")
    second = _columns_line(cloud, f"{world.catalog}.sales.liquor_retail")
    third = _columns_line(cloud, f"{world.catalog}.sales.liquor")
    fourth = _columns_line(cloud, f"{world.catalog}.sales.liquor_archive")
    ledger = _columns_line(cloud, f"{world.catalog}.crm.beverage_ledger")

    assert "c39 (Int64), … (5 more)" in first and "c40" not in first
    assert "c19 (Int64)" in second and "more)" not in second
    assert "c19 (Int64)" in third and "more)" not in third
    # Fourth name-matched table and search-only table both stay at MAX_COLUMNS (12).
    assert "c11 (Int64), … (8 more)" in fourth and "c12" not in fourth
    assert "s11 (Int64), … (8 more)" in ledger and "s12" not in ledger
    # Listing order keeps all four name matches ahead of the search-only table.
    listed_names = [line[2:].split(": ", 1)[0] for line in _listed(cloud)]
    assert listed_names[:5] == [
        f"{world.catalog}.sales.liquor_retail_wholesale",
        f"{world.catalog}.sales.liquor_retail",
        f"{world.catalog}.sales.liquor",
        f"{world.catalog}.sales.liquor_archive",
        f"{world.catalog}.crm.beverage_ledger",
    ]
    # On-device keeps LOCAL_MAX_COLUMNS (6) even for name-matched tables.
    local_first = _columns_line(blocks["local"], f"{world.catalog}.sales.liquor_retail_wholesale")
    assert "c05 (Int64), … (39 more)" in local_first and "c06" not in local_first


@pytest.fixture
def register_flow():
    """Registers a flow as the catalog keeps one, with the tables it reads and writes; removed after the test."""
    made: list[int] = []

    def register(name: str, namespace_id: int, *, reads=(), writes=(), description: str | None = None) -> int:
        with get_db_context() as db:
            row = FlowRegistration(
                name=name,
                description=description,
                flow_path=f"/tmp/{name}.yaml",
                namespace_id=namespace_id,
                owner_id=1,
            )
            db.add(row)
            db.flush()
            db.add_all([CatalogTableReadLink(table_id=table_id, registration_id=row.id) for table_id in reads])
            db.query(CatalogTable).filter(CatalogTable.id.in_(list(writes))).update(
                {CatalogTable.source_registration_id: row.id}, synchronize_session=False
            )
            db.commit()
            made.append(row.id)
            return row.id

    try:
        yield register
    finally:
        with get_db_context() as db:
            db.query(CatalogTable).filter(CatalogTable.source_registration_id.in_(made)).update(
                {CatalogTable.source_registration_id: None}, synchronize_session=False
            )
            db.query(CatalogTableReadLink).filter(CatalogTableReadLink.registration_id.in_(made)).delete(
                synchronize_session=False
            )
            db.query(FlowRegistration).filter(FlowRegistration.id.in_(made)).delete(synchronize_session=False)
            db.commit()


def _flows_listed(block: str) -> str:
    return block.split("Flows that may fit the question", 1)[1]


def test_the_block_names_the_flows_under_their_schema_and_lists_those_that_fit_with_what_they_read_and_write(
    client, world, register_flow, monkeypatch
):
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: _Recording())
    say(world.field("orders", "card_number"), "confidentiality", "restricted")
    loader = register_flow(
        "nightly orders load",
        world.sales_id,
        reads=[world.customers_id],
        writes=[world.orders_id],
        description="Loads the orders every night.",
    )
    register_flow("card_number audit", world.crm_id, description="Checks each card_number.")

    block = _block(_messages(client, f"What workflows do we have for {world.catalog} orders?", catalog=True))

    assert block is not None and "Registered flows they may use: " in block
    overview = _section(block, world.catalog)
    assert '\n- sales (1 table, 1 flow)\n  tables: orders\n  flows: "nightly orders load"' in overview
    assert "- crm (1 table, 1 flow)" in overview
    fitting = _flows_listed(block)
    first = [line for line in fitting.splitlines() if line.startswith("- ")][0]
    assert first == f'- "nightly orders load" in {world.catalog}.sales: Loads the orders every night.'
    assert f"  reads: {world.key('customers')}\n  writes: {world.key('orders')}\n  last run: it has not run" in fitting
    # a kept-back column's name never goes, in a flow's name or its description
    assert "card_number" not in block and "Checks each" not in block

    done = _chat(client, f"What workflows do we have for {world.catalog} orders?", catalog=True)
    flows = {s["id"]: s for s in done["sent"]["sources"] if s["kind"] == "flow"}
    assert flows[loader]["name"] == "nightly orders load" and flows[loader]["offered"] is True
    assert not any(s.get("chosen") for s in flows.values())


def test_a_reply_names_a_flow_between_backticks_or_quotes_and_one_only_named_on_a_flows_line_becomes_a_source(
    client, world, register_flow, monkeypatch
):
    monkeypatch.setattr(catalog_context, "MAX_FLOWS", 1)
    loader = register_flow("nightly orders load", world.sales_id, writes=[world.orders_id])
    cleanup = register_flow("customer cleanup", world.crm_id)
    question = f"What does the nightly orders load of {world.catalog} do?"

    reply = "The nightly orders load writes your orders, and a customer cleanup runs beside it."
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: _Recording(reply=reply))
    done = _chat(client, question, catalog=True)
    assert not [s for s in done["sent"]["sources"] if s["kind"] == "flow" and s.get("chosen")]

    reply = 'The flow `nightly orders load` writes your orders; "customer cleanup" runs beside it.'
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: _Recording(reply=reply))
    done = _chat(client, question, catalog=True)
    chosen = {s["id"]: s["name"] for s in done["sent"]["sources"] if s["kind"] == "flow" and s.get("chosen")}
    assert chosen == {loader: "nightly orders load", cleanup: "customer cleanup"}
    assert not [s for s in done["sent"]["sources"] if s["kind"] == "table" and s.get("chosen")]


def test_flows_fit_by_name_then_by_the_tables_listed_then_any_table_then_the_newest():
    from datetime import datetime
    from types import SimpleNamespace

    def flow(flow_id: int, name: str, read=(), written=(), day: int = 1):
        tables = lambda ids: [SimpleNamespace(id=i) for i in ids]  # noqa: E731
        return SimpleNamespace(
            id=flow_id,
            name=name,
            tables_read=tables(read),
            tables_produced=tables(written),
            updated_at=datetime(2026, 1, day),
        )

    flows = [
        flow(1, "untitled", day=9),
        flow(2, "reads elsewhere", read=[70]),
        flow(3, "feeds the listed table", written=[5]),
        flow(4, "liquor sales flow"),
        flow(5, "liquor stock"),
        flow(6, "untitled older", day=2),
    ]
    words = catalog_context._question_words("what does the liquor sales flow do")

    fitting = catalog_context._fitting_flows(flows, words, {5}, 5)

    assert [f.id for f in fitting] == [4, 5, 3, 2, 1]


def test_flows_fit_by_the_words_their_name_and_summary_hold_between_them_and_on_a_tie_by_the_name():
    from datetime import datetime
    from types import SimpleNamespace

    def flow(flow_id: int, name: str, written=()):
        tables = [SimpleNamespace(id=i) for i in written]
        when = datetime(2026, 1, flow_id)
        return SimpleNamespace(id=flow_id, name=name, tables_read=[], tables_produced=tables, updated_at=when)

    flows = [
        flow(1, "load 7"),
        flow(2, "customer report"),
        flow(3, "churn report"),
        flow(4, "export", written=[5]),
        flow(5, "weekly job"),
        flow(6, "my flow"),
        flow(7, "import"),
    ]
    summaries = {
        1: "Customers per region with their churn.",
        2: "Churn per month.",
        3: "Churn, churn and more churn.",
        5: "This flow lists churn. Use it to answer questions.",
        6: "A flow to use for each question.",
        7: None,
    }
    words = catalog_context._question_words("Which flow should I use to answer a question on customer churn by region?")

    fitting = catalog_context._fitting_flows(flows, words, {5}, 7, summaries)

    # three words in the summary, two across both, one in the name, one in the summary, then a listed table
    assert [f.id for f in fitting] == [1, 2, 3, 5, 4, 7, 6]
    assert [f.id for f in catalog_context._fitting_flows(flows, words, {5}, 1, summaries)] == [1]


def test_a_flow_is_found_by_its_summary_which_goes_alone_and_not_by_one_that_names_a_kept_column(
    client, world, register_flow, monkeypatch
):
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: _Recording())
    monkeypatch.setattr(catalog_context, "MAX_FLOWS", 2)
    say(world.field("orders", "card_number"), "confidentiality", "restricted")
    lapsed = register_flow(
        "load 7",
        world.sales_id,
        description="# Lapsed\n\nFinds **customers** who quit\nordering zirconium.\n\n- Reads the DETAILCANARY rows.",
    )
    register_flow("load 8", world.sales_id, description="Quit ordering zirconium, per card\\_number.\n\nMore.")
    for name in ("job a", "job b"):
        register_flow(name, world.sales_id, writes=[world.orders_id] if name == "job a" else [])

    question = "Which flow should I use to see who quit ordering zirconium?"
    done = _chat(client, question, catalog=True)
    block = _block(_messages(client, question, catalog=True))

    fitting = _flows_listed(block)
    listed = [line for line in fitting.splitlines() if line.startswith("- ")]
    assert "whose name or description holds words of the question first" in block
    assert listed[0] == f'- "load 7" in {world.catalog}.sales: Finds customers who quit ordering zirconium.'
    assert len(listed) == 2 and not any("load 8" in line for line in listed)
    assert "DETAILCANARY" not in block and "card" not in fitting
    assert next(s["id"] for s in done["sent"]["sources"] if s["kind"] == "flow") == lapsed


def test_a_kept_name_with_underscores_around_it_withholds_the_summary():
    from types import SimpleNamespace

    kept = SimpleNamespace(names={"__salary__"}, complete=True)

    def sent(text: str) -> str | None:
        flow = SimpleNamespace(description=text, summary=flow_summary(text))
        return catalog_context._summary(flow, kept)

    assert sent("Averages __salary__ per team.") is None
    assert sent("Averages __pay__ per team.\n\nReads __salary__.") == "Averages pay per team."
    assert sent("") is None


def test_the_catalogs_rules_say_which_flow_to_name_for_a_question_and_that_none_may_fit(client, open_flow, monkeypatch):
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: _Recording())
    question = "Which flow should I use to see who stopped ordering?"
    for extra in ({}, {"flow_id": open_flow}):
        system = _messages(client, question, catalog=True, **extra)[0]["content"]
        rules = " ".join(system.split())
        assert "When the person asks which flow to use, run or open for a question, a task or advice" in rules
        assert "When no listed flow fits what they want, say so in one sentence" in rules


def _add_virtual_table(world, schema_id: int, name: str, columns: list[tuple[str, str]], producer: int | None) -> int:
    """A virtual table as the catalog keeps one: columns and a producer flow, no stored rows; dropped with the world."""
    with get_db_context() as db:
        row = CatalogTable(
            name=name,
            namespace_id=schema_id,
            owner_id=1,
            storage_format="delta",
            schema_json=json.dumps([{"name": n, "dtype": t} for n, t in columns]),
            table_type="virtual",
            producer_registration_id=producer,
            column_count=len(columns),
        )
        db.add(row)
        db.commit()
        table_id = row.id
    schema = "sales" if schema_id == world.sales_id else "crm"
    world.extra.append((table_id, Path(f"/nonexistent/{world.catalog}_{name}"), f"{world.catalog}.{schema}.{name}"))
    return table_id


def test_a_virtual_table_is_listed_as_one_with_the_flow_that_produces_it_and_the_finder_leaves_it_out(
    client, world, register_flow, monkeypatch
):
    say(world.field("orders", "card_number"), "confidentiality", "restricted")
    producer = register_flow("top orders flow", world.sales_id, reads=[world.orders_id])
    columns = [("card_number", "String"), ("total", "Float64")]
    view = _add_virtual_table(world, world.sales_id, "top_orders", columns, producer)
    key = f"{world.catalog}.sales.top_orders"
    question = f"Do you know {key}?"
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: _Recording(reply=f"Yes: `{key}` is a virtual table."))

    block = _block(_messages(client, question, catalog=True))

    assert block is not None and "Virtual tables among them: 1, each marked (virtual)." in block
    overview = _section(block, world.catalog)
    assert (
        '\n- sales (2 tables, 1 flow)\n  tables: orders, top_orders (virtual)\n  flows: "top orders flow"' in overview
    )
    # a column named as one kept back in another table is left out of a virtual table's columns
    assert f"- {key} (a virtual table)\n  columns: total (Float64)\n  1 column kept back from AI." in block
    assert "card_number" not in block
    assert f"  reads: {world.key('orders')}\n  writes: {key}\n" in _flows_listed(block)

    done = _chat(client, question, catalog=True)
    source = next(s for s in done["sent"]["sources"] if s["name"] == key)
    assert source["id"] == view and source["chosen"] is True and source["virtual"] is True
    assert not any(s.get("virtual") for s in done["sent"]["sources"] if s["name"] != key)

    with get_db_context() as db:
        user = PydanticUser(id=1, username="local_user")
        found = catalog_context.candidate_tables(db, user, question, limit=20)
        assert view not in {t.id for t in found.tables}
        assert view not in {t.id for tables in found.named.values() for t in tables}
