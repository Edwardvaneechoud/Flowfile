"""A question that names no table, through the routes, on the session's worker, with a recorder at the provider: the
assistant picks a table from a menu of names, types and accepted descriptions, a pick off the menu goes back once, the
ask reads the table picked and says it was picked; a confidential table and a restricted column are not on the menu;
when no table fits the ask ends without one."""

import json

import pytest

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
