"""A question that names no table, through the routes, on the session's worker, with a recorder at the provider: the
assistant picks a table from a menu of names, types and accepted descriptions, a pick off the menu goes back once, the
ask reads the table picked and says it was picked; a confidential table and a restricted column are not on the menu;
when no table fits the ask ends without one; the tables near the page, and those the asker's open flow reads, come
first on the menu, and a table the person named in an earlier message reaches it. The record counts the menu's tables,
marks the one chosen and names where it looked first. A virtual table is never read: an ask or a profile over one, and
a question the finder found no table for that names one, end saying so, with no model's words beside it. A remote
catalog's tables join the menu near the page or named, fill it only where that catalog is of record, and one that does
not answer leaves this install's own menu as it was after a short wait."""

import json
import time
from datetime import datetime
from types import SimpleNamespace

import polars as pl
import pytest

from flowfile_core import flow_file_handler
from flowfile_core.ai.context import catalog as catalog_context
from flowfile_core.assistant import ask, find_tables
from flowfile_core.catalog import table_sources
from flowfile_core.catalog.semantic import remote
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import CatalogDashboard, CatalogTable
from flowfile_core.schemas import input_schema
from flowfile_core.schemas.catalog_schema import CatalogTableOut, NamespaceTree
from tests.ai.fake_providers import fake_litellm
from tests.semantic.world import add_table, build_world, drop_world, say


@pytest.fixture(autouse=True)
def _setup(running_worker, monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test")
    monkeypatch.delenv("FLOWFILE_AI_SEND_DATA", raising=False)


def _ask(client, **body) -> dict:
    started = client.post("/ai/assistant/ask", json={"provider": "openai", **body})
    assert started.status_code == 200, started.text
    task = client.get(f"/ai/assistant/tasks/{started.json()['id']}")
    assert task.status_code == 200, task.text
    return task.json()


def test_a_question_naming_no_table_is_answered_from_the_table_the_assistant_picks(client, monkeypatch):
    world = build_world(owner_id=1)
    try:
        say(world.field("orders", "card_number"), "confidentiality", "restricted")
        say(world.dataset("customers"), "confidentiality", "confidential")
        say(world.dataset("orders"), "description", "One row per order placed in the shop.")
        orders = world.key("orders")
        code = (
            '```python\nanswer = orders.group_by(["region"]).agg(ff.col("amount").sum().alias("total"))'
            '.sort(["total"], descending=[True])\n```'
        )
        recorder = fake_litellm(
            monkeypatch, [json.dumps({"tables": ["shop.sales.receipts"]}), json.dumps({"tables": [orders]}), code]
        )

        task = _ask(client, question="Total amount per region?", find_tables=True)

        menu = recorder.first_prompt()
        assert f"- {orders}: One row per order placed in the shop." in menu and "region (String)" in menu
        assert world.key("customers") not in menu
        assert "card_number" not in recorder.sent and "CARDVAL" not in recorder.sent
        assert "shop.sales.receipts" in recorder.calls[1][-1]["content"]
        assert task["picked"] == [{"table_id": world.orders_id, "name": orders}]
        assert task["tables"] == [{"table_id": world.orders_id, "name": orders}]
        assert task["sentence"] == "Highest total first: West: 25.00, East: 12.00 and North: 3.00."
        assert (task["sent"]["calls"], task["sent"]["level"]) == (["find", "find", "ask"], "structure")
        on_menu = [line for line in menu.splitlines() if line.startswith("- ")]
        offered = [s for s in task["sent"]["sources"] if s.get("offered")]
        assert len(offered) == len(on_menu) and "looked_first" not in task["sent"]
        [chosen] = [s for s in task["sent"]["sources"] if s.get("chosen")]
        assert (chosen["name"], chosen["offered"], chosen["used"]) == (orders, True, ["amount", "region"])

        say(world.dataset("orders"), "description", "One row per order; the buyer's email is in crm.customers.")
        recorder = fake_litellm(monkeypatch, [json.dumps({"tables": [], "none": "No table holds rainfall."})])
        none = _ask(client, question="How much did it rain last week?", find_tables=True)

        assert f"- {orders}\n" in recorder.first_prompt() and "email" not in recorder.sent
        assert (none["outcome"], none["reason"]) == ("abstain", "no_table_found")
        assert none["model_said"]["text"] == "No table holds rainfall." and "picked" not in none
        assert (none["sent"]["calls"], none["sent"]["level"]) == (["find"], "structure")
    finally:
        drop_world(world)


def test_the_tables_near_the_page_come_first_and_a_near_that_is_gone_changes_nothing(client, monkeypatch):
    world = build_world(owner_id=1)
    tile = {"id": "t1", "type": "table", "table_id": world.orders_id, "x": 0, "y": 0, "w": 6, "h": 4}
    with get_db_context() as db:
        dashboard = CatalogDashboard(
            name="Near", layout_json=json.dumps({"tiles": [tile]}), layout_version=1, created_by=1
        )
        unreadable = CatalogDashboard(
            name="Unreadable", layout_json=json.dumps({"tiles": [{"id": "t2", "type": "map"}]}), created_by=1
        )
        db.add_all([dashboard, unreadable])
        db.commit()
        dashboard_id, unreadable_id = dashboard.id, unreadable.id
    try:
        looked: list = []

        def first_on_menu(near: dict | None) -> str:
            recorder = fake_litellm(monkeypatch, [json.dumps({"tables": [], "none": "No table holds rainfall."})])
            task = _ask(client, question="How much did it rain last week?", find_tables=True, near=near)
            assert task["reason"] == "no_table_found"
            listed = [line for line in recorder.first_prompt().splitlines() if line.startswith("- ")]
            # the record counts the whole menu, marks what came from near the page and names where that was
            assert len([s for s in task["sent"]["sources"] if s.get("offered")]) == len(listed)
            near_names = [s["name"] for s in task["sent"]["sources"] if s.get("near")]
            looked.append((task["sent"].get("looked_first"), near_names))
            return listed[0]

        newest_first = first_on_menu(None)
        assert newest_first.startswith(f"- {world.key('customers')}")
        assert first_on_menu({"namespace_id": world.sales_id}).startswith(f"- {world.key('orders')}")
        assert first_on_menu({"dashboard_id": dashboard_id}).startswith(f"- {world.key('orders')}")
        assert first_on_menu({"namespace_id": 10**6, "dashboard_id": 10**6}) == newest_first
        assert first_on_menu({"dashboard_id": unreadable_id}) == newest_first
        assert looked == [
            (None, []),
            ({"kind": "schema", "name": "sales"}, [world.key("orders")]),
            ({"kind": "dashboard", "name": "Near"}, [world.key("orders")]),
            (None, []),
            (None, []),
        ]
    finally:
        with get_db_context() as db:
            db.query(CatalogDashboard).filter(CatalogDashboard.id.in_([dashboard_id, unreadable_id])).delete()
            db.commit()
        drop_world(world)


def test_the_tables_the_open_flow_reads_come_first_and_another_persons_flow_changes_nothing(client, monkeypatch):
    world = build_world(owner_id=1)
    flows = []

    def reader_flow(user_id: int, **reader) -> int:
        flow_id = flow_file_handler.add_flow(user_id=user_id, persist=False)
        flows.append((flow_id, user_id))
        flow = flow_file_handler.get_flow(flow_id, user_id)
        flow.add_catalog_reader(input_schema.NodeCatalogReader(flow_id=flow_id, node_id=1, **reader))
        return flow_id

    looked: list = []

    def first_on_menu(near: dict | None) -> str:
        recorder = fake_litellm(monkeypatch, [json.dumps({"tables": [], "none": "No table holds rainfall."})])
        task = _ask(client, question="How much did it rain last week?", find_tables=True, near=near)
        assert task["reason"] == "no_table_found"
        looked.append((task["sent"].get("looked_first") or {}).get("kind"))
        return next(line for line in recorder.first_prompt().splitlines() if line.startswith("- "))

    try:
        mine = reader_flow(1, catalog_full_table_name=world.key("orders"))
        theirs = reader_flow(2, catalog_table_id=world.orders_id)

        newest_first = first_on_menu(None)
        assert newest_first.startswith(f"- {world.key('customers')}")
        assert first_on_menu({"flow_id": mine}).startswith(f"- {world.key('orders')}")
        assert first_on_menu({"flow_id": theirs}) == newest_first
        assert looked == [None, "flow", None]
    finally:
        for flow_id, user_id in flows:
            flow_file_handler.delete_flow(flow_id, user_id)
        drop_world(world)


def test_the_finder_reads_the_chat_so_far_without_a_reply_naming_a_column_kept_from_ai(client, monkeypatch):
    world = build_world(owner_id=1)
    try:
        say(world.field("orders", "card_number"), "confidentiality", "restricted")
        turns = [
            {"role": "user", "content": "How do I join the orders to the customers?"},
            {"role": "assistant", "content": "Join them on customer_id."},
            {"role": "assistant", "content": "Or join them on card_number."},
        ]
        recorder = fake_litellm(monkeypatch, [json.dumps({"tables": [], "none": "No table fits."})])

        task = _ask(client, question="how many records join", find_tables=True, send_values=True, turns=turns)

        message = recorder.first_prompt()
        chat = message.split("## The chat so far\n", 1)[1].split("\n## Question\n", 1)
        assert chat[0].splitlines() == [
            "- The person: How do I join the orders to the customers?",
            "- The assistant: Join them on customer_id.",
        ]
        assert chat[1] == "how many records join" and "card_number" not in recorder.sent
        assert (task["reason"], task["sent"]["turns"]) == ("no_table_found", 2)
    finally:
        drop_world(world)


def test_a_table_the_person_named_earlier_reaches_the_menu_and_an_assistant_turn_naming_one_does_not(
    client, monkeypatch
):
    world = build_world(owner_id=1)
    try:
        # a newer table, so with two places on the menu the orders table is not among the newest
        add_table(world, world.crm_id, "visits", pl.DataFrame({"visit_id": [1], "page": ["home"]}), owner_id=1)
        monkeypatch.setattr(find_tables, "MAX_TABLES", 2)
        orders = world.key("orders")

        def menu(turns: list[dict]) -> list[str]:
            recorder = fake_litellm(monkeypatch, [json.dumps({"tables": [], "none": "No table fits."})])
            task = _ask(client, question="how many records join", find_tables=True, send_values=True, turns=turns)
            assert task["reason"] == "no_table_found"
            listed = recorder.first_prompt().split("\n## The chat so far", 1)[0]
            return [line[2:].split(": ")[0] for line in listed.splitlines() if line.startswith("- ")]

        assert orders not in menu([])
        assert orders in menu([{"role": "user", "content": f"What is in {orders}?"}])
        assert orders not in menu([{"role": "assistant", "content": f"What is in {orders}?"}])
    finally:
        drop_world(world)


def test_a_virtual_table_is_never_read_and_the_card_says_that_it_is_one(client, monkeypatch):
    world = build_world(owner_id=1)
    with get_db_context() as db:
        row = CatalogTable(
            name="top_orders",
            namespace_id=world.sales_id,
            owner_id=1,
            storage_format="delta",
            schema_json=json.dumps([{"name": "total", "dtype": "Float64"}]),
            table_type="virtual",
        )
        db.add(row)
        db.commit()
        view = row.id
    key = f"{world.catalog}.sales.top_orders"
    said = "This data cannot be read here because it is a virtual table."
    try:
        recorder = fake_litellm(monkeypatch, [])
        asked = _ask(client, question="How many rows does it have?", table_ids=[view])
        assert (asked["outcome"], asked["reason"], asked["message"]) == ("abstain", "virtual_table", said)
        assert "top_orders" in asked["detail"] and "is a virtual table" in asked["detail"]
        assert recorder.calls == []

        started = client.post("/ai/assistant/profile", json={"provider": "openai", "table_id": view})
        assert started.status_code == 200, started.text
        profiled = client.get(f"/ai/assistant/tasks/{started.json()['id']}").json()
        assert (profiled["outcome"], profiled["reason"]) == ("abstain", "virtual_table")
        assert recorder.calls == []

        # the finder's menu never holds a virtual table, so a question naming one is told why
        fake_litellm(monkeypatch, [json.dumps({"tables": [], "none": "That table is not on the list."})])
        found = _ask(client, question="How many rows does top_orders have?", find_tables=True)
        assert (found["outcome"], found["reason"], found["message"]) == ("abstain", "virtual_table", said)
        assert f"`{key}` is a virtual table" in found["detail"] and not found.get("model_said")

        # an anaphoric follow-up ("this table") whose model refusal names the virtual table from the chat
        # also ends as virtual_table with model_said cleared, never as no_table_found
        turns = [
            {"role": "user", "content": "Can you read top_orders?"},
            {"role": "assistant", "content": f"Yes. {key} is a virtual table with column total."},
        ]
        none_why = f"The mentioned virtual table {key} is not on the available table list."
        fake_litellm(monkeypatch, [json.dumps({"tables": [], "none": none_why})])
        follow = _ask(client, question="How many rows does this table have?", find_tables=True, turns=turns)
        assert (follow["outcome"], follow["reason"], follow["message"]) == ("abstain", "virtual_table", said)
        assert f"`{key}` is a virtual table" in follow["detail"] and not follow.get("model_said")

        # an unrelated question with a virtual table mentioned earlier still ends as no_table_found
        fake_litellm(monkeypatch, [json.dumps({"tables": [], "none": "No table holds rainfall."})])
        none = _ask(client, question="How much did it rain last week?", find_tables=True, turns=turns)
        assert none["reason"] == "no_table_found"
    finally:
        with get_db_context() as db:
            db.query(CatalogTable).filter(CatalogTable.id == view).delete()
            db.commit()
        drop_world(world)


class _Remote:
    """A remote catalog as the finder reads it: one tree for the people in ``members``, no fact kept from AI."""

    def __init__(self, tree: list, members: tuple[int, ...] = (1,), of_record: bool = False, slow: float = 0.0):
        self.listed, self.members, self.record, self.slow, self.asked = tree, members, of_record, slow, 0

    def connection(self, user_id):
        return "remote as a member" if user_id in self.members else None

    def tree(self, user_id):
        self.asked += 1
        time.sleep(self.slow)
        return self.listed if user_id in self.members else []

    def of_record(self) -> bool:
        return self.record

    def request(self, user_id, method, path, params, body):
        return 200, {"assertions": []}


def _remote_tree(*catalogs: tuple) -> list[NamespaceTree]:
    """``(catalog, why it cannot be used here, {schema: [(table, type), ...]})`` as a remote tree, ids negative."""
    at, ids = datetime(2026, 1, 1), iter(range(-1, -100, -1))
    row = {"owner_id": 1, "created_at": at, "updated_at": at, "source": "hub"}
    columns = [{"name": "id", "dtype": "Int64"}, {"name": "total", "dtype": "Float64"}]
    roots = []
    for catalog, unusable, schemas in catalogs:
        root = NamespaceTree(id=next(ids), name=catalog, level=0, unavailable_reason=unusable, **row)
        for schema, tables in schemas.items():
            node = NamespaceTree(id=next(ids), name=schema, level=1, parent_id=root.id, **row)
            node.tables = [
                CatalogTableOut(
                    id=next(ids), name=t, namespace_id=node.id, schema_columns=columns, table_type=kind, **row
                )
                for t, kind in tables
            ]
            root.children.append(node)
        roots.append(root)
    return roots


@pytest.fixture
def lake(monkeypatch):
    """``use(remote)`` makes ``remote`` this core's remote catalog for the test, nothing kept from an earlier one."""

    def use(catalog: _Remote) -> _Remote:
        monkeypatch.setattr(table_sources, "_remote", catalog)
        table_sources._listed.clear()
        remote.forget(1)
        return catalog

    yield use
    table_sources._listed.clear()
    remote.forget(1)


def test_a_remote_catalogs_tables_join_the_menu_near_named_or_of_record_and_change_no_other_menu(lake):
    world = build_world(owner_id=1)
    me, stranger = SimpleNamespace(id=1), SimpleNamespace(id=2)
    physical, view = "physical", "virtual"
    tree = _remote_tree(
        ("lake", None, {"trade": [("invoices", physical), ("parcels", physical), ("monthly", view)]}),
        (world.catalog, None, {"sales": [("orders", physical)]}),
        ("disk", "Its tables are on the remote catalog's own disk.", {"raw": [("invoices", physical)]}),
    )
    trade = tree[0].children[0]

    def names(user=me, question="How much did it rain last week?", near_id=None) -> tuple[list[str], dict | None]:
        menu = find_tables.menu_for(user, question, "openai", ask.Near(near_id) if near_id else None)
        return [o.table.qualified_name for o in menu.offered], menu.looked_first

    try:
        own, _ = names()
        assert sorted(own) == sorted([world.key("orders"), world.key("customers")])

        catalog = lake(_Remote(tree))
        assert names() == (own, None), "a remote table neither near nor named leaves the menu as it was"
        assert names(question="How many invoices came in?") == (["lake.trade.invoices", *own], None)
        near_schema = names(near_id=trade.id)
        assert near_schema == (["lake.trade.invoices", "lake.trade.parcels", *own], {"kind": "schema", "name": "trade"})
        assert names(near_id=tree[0].id) == (near_schema[0], {"kind": "catalog", "name": "lake"})
        assert names(near_id=tree[2].id) == (own, None), "a catalog whose storage cannot be read here"
        assert names(near_id=world.sales_id)[0][0] == world.key("orders"), "this install's table keeps its name"
        assert names(stranger, near_id=trade.id) == names(stranger) and catalog.asked == 1
        menu = find_tables.menu_for(me, "How many invoices came in?", "openai")
        assert menu.offered[0].table == ask.TableSource(
            tree[0].children[0].tables[0].id, "invoices", "lake.trade.invoices", trade.id,
            [("id", "Int64"), ("total", "Float64")], source="hub",
        )  # fmt: skip

        lake(_Remote(tree, of_record=True))
        filled, looked_first = names()
        assert sorted(filled) == sorted(["lake.trade.invoices", "lake.trade.parcels", *own]) and looked_first is None
    finally:
        drop_world(world)


def test_a_remote_catalog_that_does_not_answer_costs_a_question_about_this_installs_tables_a_short_wait(
    lake, monkeypatch
):
    world = build_world(owner_id=1)
    monkeypatch.setattr(catalog_context, "REMOTE_SECONDS", 0.2)
    me = SimpleNamespace(id=1)
    try:
        own = [o.table.qualified_name for o in find_tables.menu_for(me, "How many orders?", "openai").offered]
        lake(_Remote(_remote_tree(("lake", None, {"trade": [("orders", "physical")]})), slow=3.0))

        started = time.monotonic()
        menu = find_tables.menu_for(me, "How many orders?", "openai", ask.Near(world.sales_id))

        assert time.monotonic() - started < 2.0
        assert sorted(o.table.qualified_name for o in menu.offered) == sorted(own)
    finally:
        drop_world(world)
