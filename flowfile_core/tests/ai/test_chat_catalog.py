"""The chat reads the catalog when the request says so, and when it says nothing only with no flow and nothing on the
page: the tables the person may read that fit the question, with their accepted descriptions and accepted metrics,
never a column kept from AI by name, description or metric, within its caps, and the reply's full table names marked
chosen in what was sent. Every reply the chat writes is told what Flowfile has and where."""

from __future__ import annotations

import json
from collections.abc import Iterator
from typing import Any

import polars as pl
import pytest
from fastapi.testclient import TestClient

from flowfile_core import flow_file_handler, main
from flowfile_core.ai import chat_routes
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


def test_every_reply_the_chat_writes_is_told_what_flowfile_has_and_where(client, open_flow, monkeypatch):
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: _Recording())

    for extra in ({}, {"flow_id": open_flow}, {"flow_id": open_flow, "chat_mode": "auto_agent"}):
        system = _messages(client, "Can I build a dashboard?", **extra)[0]["content"]
        assert "# What Flowfile has and where" in system, extra
