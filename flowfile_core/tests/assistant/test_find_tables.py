"""A question that names no table, through the routes, on the session's worker, with a recorder at the provider: the
assistant picks a table from a menu of names, types and accepted descriptions, a pick off the menu goes back once, the
ask reads the table picked and says it was picked; a confidential table and a restricted column are not on the menu;
when no table fits the ask ends without one; the tables near the page, and those the asker's open flow reads, come
first on the menu."""

import json

import pytest

from flowfile_core import flow_file_handler
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import CatalogDashboard
from flowfile_core.schemas import input_schema
from tests.ai.fake_providers import fake_litellm
from tests.semantic.world import build_world, drop_world, say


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

        def first_on_menu(near: dict | None) -> str:
            recorder = fake_litellm(monkeypatch, [json.dumps({"tables": [], "none": "No table holds rainfall."})])
            task = _ask(client, question="How much did it rain last week?", find_tables=True, near=near)
            assert task["reason"] == "no_table_found"
            return next(line for line in recorder.first_prompt().splitlines() if line.startswith("- "))

        newest_first = first_on_menu(None)
        assert newest_first.startswith(f"- {world.key('customers')}")
        assert first_on_menu({"namespace_id": world.sales_id}).startswith(f"- {world.key('orders')}")
        assert first_on_menu({"dashboard_id": dashboard_id}).startswith(f"- {world.key('orders')}")
        assert first_on_menu({"namespace_id": 10**6, "dashboard_id": 10**6}) == newest_first
        assert first_on_menu({"dashboard_id": unreadable_id}) == newest_first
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

    def first_on_menu(near: dict | None) -> str:
        recorder = fake_litellm(monkeypatch, [json.dumps({"tables": [], "none": "No table holds rainfall."})])
        task = _ask(client, question="How much did it rain last week?", find_tables=True, near=near)
        assert task["reason"] == "no_table_found"
        return next(line for line in recorder.first_prompt().splitlines() if line.startswith("- "))

    try:
        mine = reader_flow(1, catalog_full_table_name=world.key("orders"))
        theirs = reader_flow(2, catalog_table_id=world.orders_id)

        newest_first = first_on_menu(None)
        assert newest_first.startswith(f"- {world.key('customers')}")
        assert first_on_menu({"flow_id": mine}).startswith(f"- {world.key('orders')}")
        assert first_on_menu({"flow_id": theirs}) == newest_first
    finally:
        for flow_id, user_id in flows:
            flow_file_handler.delete_flow(flow_id, user_id)
        drop_world(world)
