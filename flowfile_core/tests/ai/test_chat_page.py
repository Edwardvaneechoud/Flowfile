"""The tables on the person's page reach the chat as the catalog shows them: the columns it may see, never a column
or a table kept from AI, a row count only when values may go, an item that is gone counted, and the reply's ``sent``
naming what went, a table's description counted as an approved fact as the assistant's ask counts it, also one the
semantic model has not accepted. A catalog's description or a model's or flow's
name that names a kept-back column does not go. The page goes right before the newest message, after the earlier
turns. A registered flow is said to be a flow, with the tables it reads and writes."""

from __future__ import annotations

import json
from collections.abc import Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient

from flowfile_core import main
from flowfile_core.ai import chat_routes
from flowfile_core.ai.data_rule import KEPT_PLACEHOLDER
from flowfile_core.ai.providers.base import StreamChunk
from flowfile_core.assistant import ask
from flowfile_core.auth.jwt import get_current_active_user
from flowfile_core.auth.models import User as PydanticUser
from flowfile_core.catalog.semantic import host, service
from flowfile_core.database.connection import get_db_context
from flowfile_core.database.models import (
    CatalogNamespace,
    CatalogTable,
    CatalogTableReadLink,
    FlowRegistration,
    GlobalArtifact,
)
from tests.semantic.world import build_world, drop_world, say


class _Recording:
    name = "openai"
    model = "gpt-test"
    supports_tools = True
    supports_streaming = True

    def __init__(self) -> None:
        self.seen: list[str] = []

    def stream(self, messages: Any, **_kw: Any):
        self.seen = [m.content or "" for m in messages]

        async def chunks():
            yield StreamChunk(content_delta="ok")
            yield StreamChunk(finish_reason="stop")

        return chunks()


@pytest.fixture
def client() -> Iterator[TestClient]:
    main.app.dependency_overrides[get_current_active_user] = lambda: PydanticUser(id=1, username="local_user")
    try:
        yield TestClient(main.app)
    finally:
        main.app.dependency_overrides.pop(get_current_active_user, None)


def test_the_chat_reads_the_tables_on_the_page_without_what_is_kept_from_ai(client, monkeypatch):
    monkeypatch.delenv("FLOWFILE_AI_SEND_DATA", raising=False)
    provider = _Recording()
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: provider)
    world = build_world(owner_id=1)
    with get_db_context() as db:
        db.get(CatalogNamespace, world.catalog_id).description = "Payments keyed by card_number"
        flow = FlowRegistration(name="Clean card_number", flow_path="/tmp/page_clean.yaml", owner_id=1)
        db.add(flow)
        db.flush()
        db.add(CatalogTableReadLink(table_id=world.orders_id, registration_id=flow.id))
        model = GlobalArtifact(
            name="Scores by card_number",
            namespace_id=world.sales_id,
            status="active",
            owner_id=1,
            source_registration_id=flow.id,
            serialization_format="joblib",
        )
        db.add(model)
        db.commit()
        flow_id, model_id = flow.id, model.id
    try:
        say(world.field("orders", "card_number"), "confidentiality", "restricted")
        say(world.dataset("customers"), "confidentiality", "confidential")
        say(world.dataset("orders"), "description", "One row per order")
        refs = [
            {"kind": "table", "id": world.orders_id},
            {"kind": "table", "id": world.customers_id},
            {"kind": "table", "id": 987654},
            {"kind": "namespace", "id": world.catalog_id},
            {"kind": "artifact", "id": model_id},
        ]

        def chat(send_values: bool) -> tuple[str, dict[str, Any]]:
            body = {
                "provider": "openai",
                "send_values": send_values,
                "messages": [{"role": "user", "content": "What is this?"}],
                "page": {"name": "catalog", "refs": refs},
            }
            response = client.post("/ai/chat/stream", json=body)
            assert response.status_code == 200, response.text
            done = json.loads(response.text.split("event: done\ndata: ", 1)[1].split("\n", 1)[0])
            return next(m for m in provider.seen if m.startswith("## On the page")), done["sent"]

        page, sent = chat(False)

        assert f"Table {world.key('orders')}" in page and "region (String)" in page and "amount (Float64)" in page
        assert "card_number" not in "\n".join(provider.seen) and "1 column kept back from AI." in page
        assert f"Table {world.key('customers')}: kept back from AI." in page
        assert "email" not in page and "segment" not in page
        assert "1 more item on the page left out" in page
        assert "Rows:" not in page
        assert f"Catalog {world.catalog}" in page and "Payments keyed" not in page
        assert f'Model "Scores by {KEPT_PLACEHOLDER}"' in page
        assert f'Made by the flow: "Clean {KEPT_PLACEHOLDER}"' in page
        assert "What is on the person's page" in provider.seen[0]
        assert "given no flow and no table" not in provider.seen[0]
        assert [(s["name"], s["kind"]) for s in sent["sources"]] == [
            (world.key("orders"), "table"),
            (world.key("customers"), "table"),
            (world.catalog, "namespace"),
            (f"Scores by {KEPT_PLACEHOLDER}", "artifact"),
        ]
        assert sent["level"] == "structure"
        assert "Description: One row per order" in page and sent["facts"] == {"descriptions": 1}

        page, sent = chat(True)

        assert "Rows: 6" in page and sent["level"] == "values"
    finally:
        with get_db_context() as db:
            db.query(GlobalArtifact).filter(GlobalArtifact.id == model_id).delete()
            db.query(CatalogTableReadLink).filter(CatalogTableReadLink.registration_id == flow_id).delete()
            db.query(FlowRegistration).filter(FlowRegistration.id == flow_id).delete()
            db.commit()
        drop_world(world)


def test_a_catalog_description_the_model_has_not_accepted_counts_as_the_ask_counts_it(client, monkeypatch):
    provider = _Recording()
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: provider)
    world = build_world(owner_id=1)
    try:
        with get_db_context() as db:
            db.get(CatalogTable, world.orders_id).description = "Orders as the shop took them"
            db.commit()
        service.maybe_sync(force=True)
        assert "description" not in host.host().gloss.current(world.dataset("orders"))
        body = {
            "provider": "openai",
            "messages": [{"role": "user", "content": "What is this table for?"}],
            "page": {"name": "catalog", "refs": [{"kind": "table", "id": world.orders_id}]},
        }
        response = client.post("/ai/chat/stream", json=body)
        assert response.status_code == 200, response.text
        done = json.loads(response.text.split("event: done\ndata: ", 1)[1].split("\n", 1)[0])
        page = next(m for m in provider.seen if m.startswith("## On the page"))
        table = ask.TableSource(world.orders_id, "orders", world.key("orders"), world.sales_id)
        asked = ask._semantic_facts(PydanticUser(id=1, username="local_user"), [ask._Source("o", "", {}, table)])

        assert "Description: Orders as the shop took them" in page
        assert done["sent"]["facts"] == {"descriptions": 1} and asked.record()["descriptions"] == 1
    finally:
        drop_world(world)


def test_the_page_goes_right_before_the_newest_message_after_the_earlier_turns(client, monkeypatch):
    provider = _Recording()
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: provider)
    world = build_world(owner_id=1)
    try:
        body = {
            "provider": "openai",
            "messages": [
                {"role": "user", "content": "What does the flow do?"},
                {"role": "assistant", "content": "It sums the amounts per region."},
                {"role": "user", "content": "What is this?"},
            ],
            "page": {"name": "catalog", "refs": [{"kind": "table", "id": world.orders_id}]},
        }
        response = client.post("/ai/chat/stream", json=body)
        assert response.status_code == 200, response.text
        turns = [m if not m.startswith("## On the page") else "page" for m in provider.seen[1:]]

        assert turns == ["What does the flow do?", "It sums the amounts per region.", "page", "What is this?"]
    finally:
        drop_world(world)


def test_a_registered_flow_is_described_as_a_flow_with_the_tables_it_reads_and_writes(client, monkeypatch):
    provider = _Recording()
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: provider)
    world = build_world(owner_id=1)
    with get_db_context() as db:
        flow = FlowRegistration(name="Orders per customer", flow_path="/tmp/page_orders_per_customer.yaml", owner_id=1)
        db.add(flow)
        db.flush()
        db.add(CatalogTableReadLink(table_id=world.orders_id, registration_id=flow.id))
        db.get(CatalogTable, world.customers_id).source_registration_id = flow.id
        # a virtual table keeps its flow as its producer, not as the flow that wrote it
        view = CatalogTable(
            name="orders_view",
            namespace_id=world.sales_id,
            owner_id=1,
            storage_format="delta",
            schema_json="[]",
            table_type="virtual",
            producer_registration_id=flow.id,
        )
        db.add(view)
        db.commit()
        flow_id, view_id = flow.id, view.id
    try:
        body = {
            "provider": "openai",
            "messages": [{"role": "user", "content": "What is this?"}],
            "page": {"name": "catalog", "refs": [{"kind": "flow", "id": flow_id}]},
        }
        response = client.post("/ai/chat/stream", json=body)
        assert response.status_code == 200, response.text
        page = next(m for m in provider.seen if m.startswith("## On the page"))

        assert 'Registered flow "Orders per customer"' in page and "It is a flow, not a table" in page
        assert f"Reads the tables: {world.key('orders')}" in page
        assert f"Writes the tables: {world.key('customers')}, {world.catalog}.sales.orders_view" in page
    finally:
        with get_db_context() as db:
            db.query(CatalogTable).filter(CatalogTable.id == view_id).delete()
            db.query(CatalogTableReadLink).filter(CatalogTableReadLink.registration_id == flow_id).delete()
            db.query(FlowRegistration).filter(FlowRegistration.id == flow_id).delete()
            db.commit()
        drop_world(world)


def test_a_chat_with_no_flow_offers_to_build_a_new_flow_and_never_points_at_agent_mode(client, monkeypatch):
    provider = _Recording()
    monkeypatch.setattr(chat_routes, "resolve", lambda *_a, **_k: provider)
    world = build_world(owner_id=1)
    offer = 'Say "do it" and I\'ll build this as a new flow.'
    try:

        def chat(chat_mode: str) -> dict[str, Any]:
            body = {
                "provider": provider.name,
                "chat_mode": chat_mode,
                "messages": [{"role": "user", "content": "How do I join this to the customers?"}],
                "page": {"name": "catalog", "refs": [{"kind": "table", "id": world.orders_id}]},
            }
            response = client.post("/ai/chat/stream", json=body)
            assert response.status_code == 200, response.text
            return json.loads(response.text.split("event: done\ndata: ", 1)[1].split("\n", 1)[0])

        for chat_mode in ("auto_agent", "chat"):
            done = chat(chat_mode)

            ending = provider.seen[0].rsplit("# How a reply in this chat ends", 1)[1]
            assert (offer in ending) == (chat_mode == "auto_agent")
            assert ("selected Ask" in ending) == (chat_mode == "chat")
            assert "never mention agent mode or the Agent toggle" in ending
            assert provider.seen[-1] == "How do I join this to the customers?"
            assert not [m for m in provider.seen[1:] if "agent" in m.lower()]
            [table] = [s for s in done["sent"]["sources"] if s["kind"] == "table"]
            assert (table["name"], table["id"]) == (world.key("orders"), world.orders_id)

        provider.name = "local"
        chat("auto_agent")

        assert offer not in provider.seen[0] and "which they can open in the Designer" in provider.seen[0]
        assert provider.seen[-1] == "How do I join this to the customers?"
    finally:
        drop_world(world)
