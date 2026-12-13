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
of its schemas take turns with the search's hits."""

from __future__ import annotations

import json
from collections.abc import Iterator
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
from flowfile_core.database.models import AssistantTask
from flowfile_core.flowfile.flow_graph import FlowGraph
from flowfile_core.schemas import input_schema, schemas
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
        blocks[name] = _block(_messages(client, "Which tables are there?", catalog=True, page=sales_first))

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
